# glog

Okay, you need to log to CloudWatch for that demo today and you have a bunch of services that don't already do that?

Fear not, just fucking pipe them with glog.

## Install

```bash
go install github.com/benbenbenbenben/glog@latest
```

## Run

glog assumes your environment is setup with AWS credentials etc.

```bash
glog -cmd "tail -f something-i-need-in-cloudwatch.log" -log-group "your-log-group"
```

## Usage

```bash
$ glog

Usage of glog:
  -cmd string
        Command to run
  -log-group string
        CloudWatch log group
  -log-stream string
        CloudWatch log stream (optional, auto-generated if not provided)
```

## Ingredients

glog is decidedly fastfood. It's inorganic LLM generated ruffage that may or may not harm you and/or your family. You should implement logging to cloudwatch correctly, but you're in a rush and the service station is the only place open at 5 minutes to demo.

86% Grok 3 slop, 5% GPT-5 slop, 9% me

## License

WTFPL