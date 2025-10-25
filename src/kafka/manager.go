package kafka

import (
	"log"

	"github.com/segmentio/kafka-go"
)

type KafkaManager struct {
	Brokers []string
}

func NewKafkaManager(brokers []string) *KafkaManager {
	return &KafkaManager{
		Brokers: brokers,
	}
}

func (km *KafkaManager) CreateTopic(topic string, partitions int) error {
	conn, err := kafka.Dial("tcp", km.Brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()

	topicConfigs := []kafka.TopicConfig{
		{
			Topic:             topic,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
		},
	}

	err = conn.CreateTopics(topicConfigs...)
	if err != nil {
		return err
	}

	log.Printf("Topic '%s' created successfully with %d partitions", topic, partitions)
	return nil
}

func (km *KafkaManager) TopicExists(topic string) (bool, error) {
	conn, err := kafka.Dial("tcp", km.Brokers[0])
	if err != nil {
		return false, err
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions()
	if err != nil {
		return false, err
	}

	for _, p := range partitions {
		if p.Topic == topic {
			return true, nil
		}
	}

	return false, nil
}