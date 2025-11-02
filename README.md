# PFO 3: Rediseño como Sistema Distribuido (Cliente-Servidor) 

## Sistema de tareas distribuidas mediante sockets

Este proyecto implementa un sistema de procesamiento de tareas distribuidas en Python mediante sockets TCP. La arquitectura consta de tres componentes principales:

- **Server**: Coordinador central que gestiona los workers y distribuye las tareas
- **Workers**: Procesan las tareas enviadas por el servidor
- **Client**: Envía tareas y recibe los resultados

## Arquitectura básica

```
┌─────────────────────────────────────────────────────────┐
│                    Sistema Distribuido                   │
└─────────────────────────────────────────────────────────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
            ┌───────▼───────┐   ┌───────▼────────┐
            │    Clientes   │   │    Workers     │
            │ (envía tareas)│   │(ejecuta tareas)│
            └───────┬───────┘   └───────┬────────┘
                    │                   │
                    └─────────┬─────────┘
                              │
                    ┌─────────▼─────────┐
                    │     Servidor      │
                    │ - Cola de tareas  │
                    │ - Worker Pool     │
                    │ - Tarea Status    │
                    └───────────────────┘
```

## Features

### Server (`server.py`)
- **Gestión de la cola de tareas**: Cola segura para subprocesos para tareas pendientes
- **Worker Pool**: Mantiene la conexión con los workers disponibles
- **Seguimiento de tareas**: Supervisa el estado de las tareas (pendiente, en ejecución, completada, fallida)
- **Distribución de carga**: Asigna automáticamente las tareas a los workers disponibles
- **Comunicación con el cliente**: Gestiona el envío de tareas y las consultas de estado

### Worker (`worker.py`)
- **Ejecución de tareas**: Ejecuta diversas operaciones matemáticas y con cadenas de texto
- **Gestión de errores**: Gestiona los errores de ejecución de forma controlada
- **Informes de resultados**: Envía los resultados al servidor
- **Soporte de reconexión**: Puede reconectarse al servidor si se pierde la conexión

### Client (`client.py`)
- **Envío de tareas**: Envía tareas al servidor para su procesamiento
- **Status Polling**:  Consulta el estado de las tareas en cualquier momento
- **Recuperación de resultados**: Espera y recupera los resultados de las tareas
- **Modo interactivo**: Interfaz de línea de comandos para uso interactivo
- **Modo Batch**: Ejecuta una sola tarea desde la línea de comandos

## Operaciones admitidas

### Operaciones matemáticas
- `add`: Sumar dos números
- `subtract`: Restar dos números
- `multiply`: Multiplicar dos números
- `divide`: Dividir dos números
- `power`: Calcular la potencia (base^exponente)
- `factorial`: Calcular el factorial
- `fibonacci`: Calcular el número de Fibonacci

### Operaciones con cadenas
- `string_reverse`: Invertir una cadena
- `string_upper`: Convertir una cadena a mayúsculas

### Operaciones con listas
- `list_sum`: Sumar una lista de números

## Uso

### 1. Iniciar el servidor

```bash
python server.py
```

El servidor se iniciará en `localhost:5000` y estará a la escucha de conexiones

### 2. Iniciar Workers

En terminales separadas, inicie workers:

```bash
python worker.py localhost 5000
python worker.py localhost 5000
python worker.py localhost 5000
```

Puede iniciar varios procesos de trabajo para procesar tareas en paralelo

### 3. Ejecutar  Cliente

#### Mode interactivo

```bash
python client.py localhost 5000
```

```
> submit add 5 3
Task ID: a1b2c3d4

> status a1b2c3d4
Task a1b2c3d4:
  Status: completed
  Result: 8

> wait a1b2c3d4
Result: 8

> stats
Workers connected: 3
Pending tasks: 0

> exit
```

#### Tarea única

```bash
python client.py localhost 5000 add 5 3
Submitting task: add [5, 3]

Result: 8
```

#### Ejecutar conjunto de tests

```bash
python test_system.py
```

Esto hará lo siguiente:
1. Inicia el servidor
2. Inicia 3 workers
3. Envía múltiples tareas
4. Muestra los resultados
5. Finaliza todos los procesos

