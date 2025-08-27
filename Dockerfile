FROM golang:1.24 AS compiling_stage

WORKDIR /go/src/pipeline 

COPY go.mod .
RUN go mod download

COPY ./pipeline/pipeline.go ./pipeline/
COPY ./ringbuffer/ringbuffer.go ./ringbuffer/
COPY main.go .

RUN go install .

FROM ubuntu:latest

WORKDIR /app/

COPY --from=compiling_stage /go/bin/pipeline .

ENTRYPOINT [ "./pipeline" ]