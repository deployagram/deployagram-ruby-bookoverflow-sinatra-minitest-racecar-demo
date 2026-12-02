# BookOverflow demo (Sinatra, Minitest, Racecar producer)

A Sinatra application served by Puma. `GET /BookOverflow/suggestion?email=...` asks ClassicBooks over HTTP for a book,
publishes the suggestion for the reader to a Kafka topic as an Avro message, and responds with the book. The
suggestion is written with Racecar's producer, the one Racecar provides alongside its consumers. The schema is
registered in the Confluent Schema Registry. The service tests stub ClassicBooks with WebMock, and start a Kafka broker
and a Schema Registry in Docker.

## The application

- `GET /BookOverflow/suggestion?email=…` returns the book as JSON. A missing email gets `400` with a message, and any
  other path or method gets `404`.
- It calls `GET /ClassicBooks/random` (the HTTP client), with `Accept: application/json`.
- It publishes `{ email, suggestion }` to `SuppliedSuggestionsTopic` with `Racecar::Producer#produce_sync`. The schema is
  `schemas/com/deployagram/demo/quarkus/avro/DontForgetMessage.avsc`, the schema the other demos use.

## Run the application

```bash
bundle install
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 CLASSIC_BOOKS_URL=http://localhost:8080 \
  bundle exec ruby server.rb
```

## Run the tests

Docker must be running. `.env` holds the Deployagram licence key and cloud credentials, and `.deployagram` holds the
licence file. Both are kept out of git.

```bash
bundle install
bundle exec rake test
```

## Deployagram

- The Kafka stack and the Collector's broker and registry settings come from `Deployagram::Kafka::Stack.start_for`.
- Each run starts a new broker, so offsets begin at 0. The Collector ignores a record whose topic, partition and offset it has already seen in the run, so each demo runs against a fresh Collector.
- Racecar's producer does not return the offset of a record it writes. After the broker acknowledges the record, the test
  reads the partition's last offset with ruby-kafka, and records it with `Deployagram::Kafka.record_last_produced`.
- The test's own call to BookOverflow is recorded with `Deployagram::Inbound`, since no Proxy sees it.
- ClassicBooks is a WebMock stub, recorded with `Deployagram::WebMock`.
- The container is `BookOverflow`. The build ID is `gha-ruby-bookoverflow-sinatra-minitest-racecar-<run number>`.

## Status

- [x] Application: `lib/book_overflow/` and `server.rb`
- [x] Service tests: `test/book_overflow_test.rb`, through the Collector
- [ ] Pipeline run on GitHub, and the five secrets set

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
