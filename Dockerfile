FROM golang:1.25

RUN apt-get update && apt-get install -y librdkafka-dev

