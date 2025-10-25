package kafka

import (
	"context"
	"encoding/json"
	"log"
	// REMOVER: "mi-proyecto/kafka" <- Esto causa import circular!
	"time"
)

type KafkaService struct {
	Producer        *Producer  // Cambiar: *kafka.Producer → *Producer
	consumerCtx     context.Context
	consumerCancel  context.CancelFunc
}

// Estructura para los datos del mensaje
type MensajeData struct {
	Nombre string `json:"nombre"`
	Pais   string `json:"pais"`
	Valor  int    `json:"valor"`
}

var (
	Kafka *KafkaService
)

func InitKafka(brokers []string) error {
	Kafka = &KafkaService{}
	
	// Inicializar producer
	Kafka.Producer = NewProducer(brokers)  // Cambiar: kafka.NewProducer → NewProducer
	
	// Crear contexto independiente para el consumer
	Kafka.consumerCtx, Kafka.consumerCancel = context.WithCancel(context.Background())
	
	// Iniciar consumer
	consumer := NewConsumer(brokers, "test-group")  // Cambiar: kafka.NewConsumer → NewConsumer
	
	consumer.StartConsuming(Kafka.consumerCtx, func(msg Message) error {  // Cambiar: kafka.Message → Message
		log.Printf("🎯 CONSUMER: Procesando mensaje - ID: %s, Tipo: %s", msg.ID, msg.Type)
		
		// Convertir los datos a la estructura específica
		var datos MensajeData
		jsonData, _ := json.Marshal(msg.Data)
		json.Unmarshal(jsonData, &datos)
		
		// Mostrar el mensaje con el formato solicitado
		log.Printf("📝 DATOS: nombre: %s | valor: %d | pais: %s", 
			datos.Nombre, datos.Valor, datos.Pais)
		
		// Simular trabajo pesado (envío de email, procesamiento, etc.)
		time.Sleep(2 * time.Second)
		
		log.Printf("✅ CONSUMER: Mensaje procesado exitosamente - ID: %s", msg.ID)
		return nil
	})
	
	//log.Println("🚀 Kafka Service iniciado correctamente")
	return nil
}

// Función para limpiar recursos
func Cleanup() {
	if Kafka != nil && Kafka.consumerCancel != nil {
		Kafka.consumerCancel()
	}
	if Kafka != nil && Kafka.Producer != nil {
		Kafka.Producer.Close()
	}
}

// Método helper para enviar mensajes
func (ks *KafkaService) EnviarMensaje(tipo string, datos MensajeData) error {
	message := Message{  // Cambiar: kafka.Message → Message
		ID:        time.Now().Format("20060102150405"),
		Type:      tipo,
		Data:      datos,
		Timestamp: time.Now(),
	}

	ctx := context.Background()
	return ks.Producer.SendMessage(ctx, tipo, message)
}