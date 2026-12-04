FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ppstat .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=build /out/ppstat /app/bin/ppstat
COPY bin/conf/ /app/bin/conf/
EXPOSE 8090
ENTRYPOINT ["/app/bin/ppstat"]
