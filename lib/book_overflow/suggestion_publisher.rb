require "avro_turf/messaging"
require "logger"
require "racecar"

module BookOverflow
  # Publishes suggestions to Kafka as Avro messages, with Racecar's producer. The schema is registered under the topic's
  # value subject, and each message is encoded with the schema's id.
  class SuggestionPublisher
    DEFAULT_TOPIC = "SuppliedSuggestionsTopic".freeze
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    # on_acknowledged: called with the topic once Racecar's producer has delivered the record. The application does not
    # use it. A test can set it to observe each record.
    def initialize(brokers:, registry_url:, topic: DEFAULT_TOPIC, on_acknowledged: nil)
      @brokers = brokers
      @registry_url = registry_url
      @topic = topic
      @on_acknowledged = on_acknowledged
    end

    def publish(email:, suggestion:)
      value = messaging.encode(
        { "email" => email, "suggestion" => suggestion },
        schema_name: "DontForgetMessage",
        namespace: "com.deployagram.demo.quarkus.avro",
        subject: "#{@topic}-value",
      )
      producer.produce_sync(value: value, topic: @topic)
      @on_acknowledged&.call(@topic)
    end

    def close
      @producer = nil
    end

    private

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: @registry_url, schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end

    # Racecar's producer. It reads its settings from a Racecar::Config, with the brokers this publisher was given.
    def producer
      @producer ||= Racecar::Producer.new(config: racecar_config, logger: Logger.new(nil))
    end

    def racecar_config
      Racecar::Config.new.tap do |config|
        config.brokers = @brokers
        config.client_id = "book-overflow"
      end
    end
  end
end
