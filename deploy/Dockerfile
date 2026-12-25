FROM golang:1.27.5 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/slackline-staging ./deploy/staging

FROM alpine:3.21.0

RUN apk add --no-cache ca-certificates
COPY --from=build /out/slackline-staging /usr/local/bin/slackline-staging
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/slackline-staging"]
