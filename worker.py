import socket
import json
import logging
from typing import Any, Dict
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class TaskExecutor:
    """Ejecuta tareas con diferentes operaciones"""

    def __init__(self):
        self.operations = {
            "add": self.add,
            "subtract": self.subtract,
            "multiply": self.multiply,
            "divide": self.divide,
            "power": self.power,
            "factorial": self.factorial,
            "fibonacci": self.fibonacci,
            "string_reverse": self.string_reverse,
            "string_upper": self.string_upper,
            "list_sum": self.list_sum,
        }

    def execute(self, operation: str, args: list) -> Any:
        """Ejecutar una operación de tarea"""
        if operation not in self.operations:
            raise ValueError(f"Operación desconocida: {operation}")

        try:
            result = self.operations[operation](*args)
            return result
        except Exception as e:
            raise Exception(f"Error al ejecutar {operation}: {str(e)}")

    @staticmethod
    def add(a: float, b: float) -> float:
        time.sleep(0.5)
        return a + b

    @staticmethod
    def subtract(a: float, b: float) -> float:
        time.sleep(0.5)
        return a - b

    @staticmethod
    def multiply(a: float, b: float) -> float:
        time.sleep(0.5)
        return a * b

    @staticmethod
    def divide(a: float, b: float) -> float:
        if b == 0:
            raise ValueError("División por cero")
        time.sleep(0.5)
        return a / b

    @staticmethod
    def power(base: float, exponent: float) -> float:
        time.sleep(1)
        return base ** exponent

    @staticmethod
    def factorial(n: int) -> int:
        if n < 0:
            raise ValueError("Factorial de un número negativo")
        time.sleep(1)
        if n <= 1:
            return 1
        result = 1
        for i in range(2, n + 1):
            result *= i
        return result

    @staticmethod
    def fibonacci(n: int) -> int:
        if n < 0:
            raise ValueError("El índice de Fibonacci debe ser no negativo")
        time.sleep(1)
        if n <= 1:
            return n
        a, b = 0, 1
        for _ in range(2, n + 1):
            a, b = b, a + b
        return b

    @staticmethod
    def string_reverse(text: str) -> str:
        time.sleep(0.5)
        return text[::-1]

    @staticmethod
    def string_upper(text: str) -> str:
        time.sleep(0.5)
        return text.upper()

    @staticmethod
    def list_sum(numbers: list) -> float:
        time.sleep(0.5)
        return sum(numbers)


class DistributedWorker:
    """Worker que se conecta al servidor y procesa tareas"""

    def __init__(self, server_host: str = "localhost", server_port: int = 5000):
        self.server_host = server_host
        self.server_port = server_port
        self.socket = None
        self.executor = TaskExecutor()
        self.running = False

    def connect(self):
        """Conéctese al servidor"""
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.socket.connect((self.server_host, self.server_port))
            self.socket.sendall("WORKER".encode('utf-8'))
            logger.info(f"Conectado al servidor en {self.server_host}:{self.server_port}")
            self.running = True
        except Exception as e:
            logger.error(f"No se pudo conectar con el servidor: {e}")
            raise

    def start(self):
        """Comenzar a procesar tareas"""
        try:
            while self.running:
                try:
                    # Recibir tarea
                    task_data = self.socket.recv(4096).decode('utf-8')
                    if not task_data:
                        logger.info("Conexión cerrada por el servidor")
                        break

                    task = json.loads(task_data)
                    logger.info(f"Tarea recibida {task['id']}: {task['operation']}")

                    # Ejecutar tarea
                    result = self._process_task(task)

                    # Enviar resultado de vuelta al servidor
                    self.socket.sendall(json.dumps(result).encode('utf-8'))
                    logger.info(f"Resultado enviado para la tarea {task['id']}")

                except json.JSONDecodeError as e:
                    logger.error(f"Tarea de decodificación de error: {e}")
                except Exception as e:
                    logger.error(f"Tarea de procesamiento de errores: {e}")

        except KeyboardInterrupt:
            logger.info("Worker interrumpido")
        finally:
            self.stop()

    def stop(self):
        """Detener worker"""
        self.running = False
        if self.socket:
            self.socket.close()
        logger.info("Worker detenido")

    def _process_task(self, task: dict) -> dict:
        """Procesar una sola tarea y devolver el resultado"""
        try:
            operation = task['operation']
            args = task['args']

            logger.info(f"Ejecutando {operation} con args {args}")
            result = self.executor.execute(operation, args)

            return {
                "task_id": task['id'],
                "status": "completed",
                "result": str(result)
            }
        except Exception as e:
            logger.error(f"La ejecución de la tarea falló: {e}")
            return {
                "task_id": task['id'],
                "status": "failed",
                "result": str(e)
            }


def main():
    import sys

    server_host = sys.argv[1] if len(sys.argv) > 1 else "localhost"
    server_port = int(sys.argv[2]) if len(sys.argv) > 2 else 5000

    worker = DistributedWorker(server_host, server_port)
    worker.connect()
    worker.start()


if __name__ == "__main__":
    main()
