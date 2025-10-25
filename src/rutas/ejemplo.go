package rutas

import (
	"mi-proyecto/kafka"  // Importa desde la carpeta kafka
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

func Ejemplo_get(c *gin.Context) {
	// Usar kafka.Kafka (no services.Kafka)
	if kafka.Kafka == nil || kafka.Kafka.Producer == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"estado":  "error",
			"mensaje": "Kafka no está disponible",
		})
		return
	}

	// Crear mensaje usando kafka.MensajeData
	datos := kafka.MensajeData{
		Nombre: "César Cancino",
		Pais:   "Chile", 
		Valor:  42,
	}

	// Usar kafka.Kafka.EnviarMensaje
	err := kafka.Kafka.EnviarMensaje("web-request", datos)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"estado":  "error",
			"mensaje": "Error enviando mensaje a Kafka: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"estado":  "ok",
		"mensaje": "Mensaje enviado a Kafka correctamente",
		"id":      time.Now().Format("20060102150405"),
	})
}