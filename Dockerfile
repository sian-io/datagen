FROM golang:1.27-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/datagen ./cmd/datagen

FROM gcr.io/distroless/static-debian12

COPY --from=builder /out/datagen /datagen

ENTRYPOINT ["/datagen"]
