FROM golang:1.25-alpine

WORKDIR /app

# Solo necesario si usas el driver de Confluent/librdkafka
RUN apk add --no-cache gcc musl-dev

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Compilamos con el nombre 'consumer'
RUN go build -o consumer ./cmd


CMD ["./consumer"]