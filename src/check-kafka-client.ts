// Loads the Kafka client's native binding and prints its librdkafka version.
// The tests use injected fakes and never import the client, so without this check a missing
// or wrong prebuilt binary (downloaded by the package's install script) would pass CI and
// only fail when someone runs the consumer or verify.
import kafka from '@confluentinc/kafka-javascript';

// Both values are read from the native module, so printing them proves it loaded.
console.log(`librdkafka ${kafka.librdkafkaVersion} (${kafka.features.join(', ')})`);
