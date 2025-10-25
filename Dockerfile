# Usa la imagen oficial de Go 1.25 con Alpine
FROM golang:1.25-alpine

# Establece el directorio de trabajo
WORKDIR /app

# Copia todo el contenido del proyecto
COPY . .

# Inicializa el módulo Go si no existe
RUN if [ ! -f go.mod ]; then \
    go mod init proyecto; \
    touch go.sum; \
    fi

# Descarga las dependencias
RUN go mod download

# Compila la aplicación desde la carpeta src/
RUN go build -o main ./src/

# Expone el puerto 8080
EXPOSE 8080

# Comando para ejecutar la aplicación
CMD ["./main"]
