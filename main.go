package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/cloudwatchlogs"
)

func main() {
	cmdStr := flag.String("cmd", "", "Command to run")
	logGroup := flag.String("log-group", "", "CloudWatch log group")
	logStream := flag.String("log-stream", "", "CloudWatch log stream (optional, auto-generated if not provided)")
	flag.Parse()

	if *cmdStr == "" || *logGroup == "" {
		flag.Usage()
		os.Exit(1)
	}

	if *logStream == "" {
		hostname, _ := os.Hostname()
		*logStream = fmt.Sprintf("glog-%s-%d-%s", hostname, os.Getpid(), time.Now().Format("20060102150405"))
	}

	sess := session.Must(session.NewSessionWithOptions(session.Options{
		SharedConfigState: session.SharedConfigEnable,
	}))

	cl := cloudwatchlogs.New(sess)

	// Check if log stream exists, create if not
	var sequenceToken *string
	descInput := &cloudwatchlogs.DescribeLogStreamsInput{
		LogGroupName:        aws.String(*logGroup),
		LogStreamNamePrefix: aws.String(*logStream),
		Descending:          aws.Bool(true),
		Limit:               aws.Int64(1),
	}
	descResp, err := cl.DescribeLogStreams(descInput)
	if err != nil {
		fmt.Printf("Error describing log streams: %v\n", err)
		os.Exit(1)
	}
	if len(descResp.LogStreams) == 0 || *descResp.LogStreams[0].LogStreamName != *logStream {
		_, err = cl.CreateLogStream(&cloudwatchlogs.CreateLogStreamInput{
			LogGroupName:  aws.String(*logGroup),
			LogStreamName: aws.String(*logStream),
		})
		if err != nil {
			fmt.Printf("Error creating log stream: %v\n", err)
			os.Exit(1)
		}
		sequenceToken = nil
	} else {
		sequenceToken = descResp.LogStreams[0].UploadSequenceToken
	}

	// Run the command via shell
	cmd := exec.Command("/bin/sh", "-c", *cmdStr)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Printf("Error creating stdout pipe: %v\n", err)
		os.Exit(1)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		fmt.Printf("Error creating stderr pipe: %v\n", err)
		os.Exit(1)
	}

	if err := cmd.Start(); err != nil {
		fmt.Printf("Error starting command: %v\n", err)
		os.Exit(1)
	}

	ch := make(chan string, 1000) // Buffered channel for lines
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			ch <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			fmt.Printf("Error reading stdout: %v\n", err)
		}
	}()

	go func() {
		defer wg.Done()
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			ch <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			fmt.Printf("Error reading stderr: %v\n", err)
		}
	}()

	go func() {
		wg.Wait()
		close(ch)
	}()

	// Buffer and send to CloudWatch
	var events []*cloudwatchlogs.InputLogEvent
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	putEvents := func() error {
		if len(events) == 0 {
			return nil
		}

		// Sort by timestamp
		sort.Slice(events, func(i, j int) bool {
			return *events[i].Timestamp < *events[j].Timestamp
		})

		input := &cloudwatchlogs.PutLogEventsInput{
			LogEvents:     events,
			LogGroupName:  aws.String(*logGroup),
			LogStreamName: aws.String(*logStream),
			SequenceToken: sequenceToken,
		}

		for retries := 0; retries < 3; retries++ {
			resp, err := cl.PutLogEvents(input)
			if err == nil {
				sequenceToken = resp.NextSequenceToken
				return nil
			}

			if aerr, ok := err.(awserr.Error); ok {
				code := aerr.Code()
				if code == cloudwatchlogs.ErrCodeInvalidSequenceTokenException ||
					code == cloudwatchlogs.ErrCodeDataAlreadyAcceptedException {
					msg := aerr.Message()
					prefix := "The expected sequenceToken is: "
					if strings.Contains(msg, prefix) {
						tokenStr := strings.TrimSpace(strings.TrimPrefix(msg, prefix))
						sequenceToken = aws.String(tokenStr)
						input.SequenceToken = sequenceToken
						continue
					}
				}
			}
		}
		return fmt.Errorf("failed to put log events after retries: %v", err)
	}

loop:
	for {
		select {
		case line, ok := <-ch:
			if !ok {
				// Flush remaining
				if err := putEvents(); err != nil {
					fmt.Printf("Error putting final events: %v\n", err)
				}
				break loop
			}
			events = append(events, &cloudwatchlogs.InputLogEvent{
				Message:   aws.String(line),
				Timestamp: aws.Int64(time.Now().UnixNano() / int64(time.Millisecond)),
			})
			if len(events) >= 100 {
				if err := putEvents(); err != nil {
					fmt.Printf("Error putting events: %v\n", err)
				}
				events = nil
			}
		case <-ticker.C:
			if len(events) > 0 {
				if err := putEvents(); err != nil {
					fmt.Printf("Error putting events: %v\n", err)
				}
				events = nil
			}
		}
	}

	if err := cmd.Wait(); err != nil {
		fmt.Printf("Command finished with error: %v\n", err)
	}
}
