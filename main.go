package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cloudwatchlogstypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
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

	cfg, err := config.LoadDefaultConfig(context.TODO())
	if err != nil {
		fmt.Printf("Error loading AWS config: %v\n", err)
		os.Exit(1)
	}

	cl := cloudwatchlogs.NewFromConfig(cfg)

	// Check if log stream exists, create if not
	var sequenceToken *string

	// Ensure the log group exists; create if necessary
	_, err = cl.CreateLogGroup(context.Background(), &cloudwatchlogs.CreateLogGroupInput{
		LogGroupName: aws.String(*logGroup),
	})
	if err != nil {
		if strings.Contains(err.Error(), "ResourceAlreadyExistsException") {
			// log group already exists, ignore
		} else {
			fmt.Printf("Error creating log group: %v\n", err)
			os.Exit(1)
		}
	}

	descInput := &cloudwatchlogs.DescribeLogStreamsInput{
		LogGroupName:        aws.String(*logGroup),
		LogStreamNamePrefix: aws.String(*logStream),
		Descending:          aws.Bool(true),
		Limit:               aws.Int32(1),
	}
	descResp, err := cl.DescribeLogStreams(context.Background(), descInput)
	if err != nil {
		fmt.Printf("Error describing log streams: %v\n", err)
		os.Exit(1)
	}
	if len(descResp.LogStreams) == 0 || *descResp.LogStreams[0].LogStreamName != *logStream {
		_, err = cl.CreateLogStream(context.Background(), &cloudwatchlogs.CreateLogStreamInput{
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
	var events []cloudwatchlogstypes.InputLogEvent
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

		var lastErr error
		for retries := 0; retries < 3; retries++ {
			resp, err := cl.PutLogEvents(context.Background(), input)
			if err == nil {
				sequenceToken = resp.NextSequenceToken
				return nil
			}
			lastErr = err

			errMsg := err.Error()
			if strings.Contains(errMsg, "InvalidSequenceTokenException") || strings.Contains(errMsg, "DataAlreadyAcceptedException") {
				prefix := "The expected sequenceToken is: "
				if strings.Contains(errMsg, prefix) {
					tokenStr := strings.TrimSpace(strings.TrimPrefix(errMsg, prefix))
					sequenceToken = aws.String(tokenStr)
					input.SequenceToken = sequenceToken
					continue
				}
			}
		}
		return fmt.Errorf("failed to put log events after retries: %v", lastErr)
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
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			events = append(events, cloudwatchlogstypes.InputLogEvent{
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
