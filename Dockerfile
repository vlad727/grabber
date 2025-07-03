FROM golang:main AS builder
WORKDIR /app
COPY . /app
USER root
RUN env GOOS=linux GOARCH=amd64 && go build -o grabber /app/cmd/main.go

FROM alpine:main
WORKDIR /app
COPY --from=builder /app/grabber /app/
RUN ls /app/*
RUN  chmod u+x grabber
EXPOSE 9443
CMD ["./grabber"]
