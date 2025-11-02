import socket
import json
import logging
import time
import sys
from typing import Dict, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DistributedTaskClient:

    def __init__(self, server_host: str = "localhost", server_port: int = 5000):
        self.server_host = server_host
        self.server_port = server_port

    def _send_request(self, request: dict) -> Optional[dict]:
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((self.server_host, self.server_port))

            sock.sendall("CLIENT".encode('utf-8'))
            time.sleep(0.05)

            sock.sendall(json.dumps(request).encode('utf-8'))

            response_data = sock.recv(4096).decode('utf-8')
            if not response_data:
                return None

            response = json.loads(response_data)
            return response
        except Exception as e:
            logger.error(f"Error al enviar request: {e}")
            return None
        finally:
            if sock:
                sock.close()

    def connect(self):
        logger.info(f"El cliente está listo para conectarse a {self.server_host}:{self.server_port}")

    def disconnect(self):
        logger.info("Cliente desconectado")

    def submit_task(self, operation: str, args: list) -> Optional[str]:
        """Enviar una tarea al servidor y devolver el ID de la tarea"""
        try:
            request = {
                "command": "submit_task",
                "operation": operation,
                "args": args
            }
            response = self._send_request(request)
            if not response:
                return None

            if response['status'] == 'success':
                task_id = response['task_id']
                logger.info(f"Tarea enviada correctamente. ID de la tarea: {task_id}")
                return task_id
            else:
                logger.error(f"No se pudo enviar la tarea: {response}")
                return None
        except Exception as e:
            logger.error(f"Error al enviar la tarea: {e}")
            return None

    def get_task_status(self, task_id: str) -> Optional[Dict]:
        """Obtener el estado de una tarea"""
        try:
            request = {
                "command": "get_status",
                "task_id": task_id
            }
            response = self._send_request(request)
            if not response:
                return None

            if response['status'] == 'success':
                return response['task']
            else:
                logger.warning(f"Tarea no encontrada: {task_id}")
                return None
        except Exception as e:
            logger.error(f"Error al obtener el estado de la tarea: {e}")
            return None

    def wait_for_result(self, task_id: str, max_wait: int = 300, poll_interval: float = 1) -> Optional[Dict]:
        """Espera a que se complete una tarea y devuelve el resultado"""
        start_time = time.time()
        while time.time() - start_time < max_wait:
            task = self.get_task_status(task_id)
            if task is None:
                logger.warning(f"Tarea {task_id} no encontrada")
                return None

            if task['status'] in ['completed', 'failed']:
                logger.info(f"Tarea {task_id} finalizada cpn status: {task['status']}")
                return task

            logger.info(f"Tarea {task_id} status: {task['status']} (espera...)")
            time.sleep(poll_interval)

        logger.warning(f"Tarea {task_id} no se completó en {max_wait} segundos")
        return None

    def get_server_stats(self) -> Optional[Dict]:
        """Obtener estadísticas del servidor"""
        try:
            request = {"command": "get_stats"}
            response = self._send_request(request)
            if not response:
                return None

            if response['status'] == 'success':
                return response
            else:
                logger.error(f"No se pudieron obtener las estadísticas: {response}")
                return None
        except Exception as e:
            logger.error(f"Error al obtener las estadísticas: {e}")
            return None

    def submit_and_wait(self, operation: str, args: list, max_wait: int = 300) -> Optional[Dict]:
        """Envía una tarea y espera su resultado"""
        task_id = self.submit_task(operation, args)
        if task_id is None:
            return None

        result = self.wait_for_result(task_id, max_wait)
        return result


def interactive_mode(client: DistributedTaskClient):
    """Modo interactivo para el cliente"""
    print("\n=== Cliente de tarea distribuida ===")
    print("Operaciones disponibles: add, subtract, multiply, divide, power, factorial, fibonacci,")
    print("                      string_reverse, string_upper, list_sum")
    print("Escribe «help» para ver los comandos, «exit» para salir\n")

    while True:
        try:
            user_input = input("> ").strip()

            if not user_input:
                continue

            if user_input.lower() == "exit":
                break

            if user_input.lower() == "help":
                print("""
Commands:
  submit <operation> <arg1> <arg2> ...   - Enviar una tarea
  status <task_id>                       - Verificar el estado de la tarea
  wait <task_id>                         - Espere el resultado de la tarea
  stats                                  - Mostrar estadísticas del servidor
  help                                   - Mostrar este mensaje
  exit                                   - Exit cliente
                """)
                continue

            if user_input.lower() == "stats":
                stats = client.get_server_stats()
                if stats:
                    print(f"Workers conectados: {stats.get('workers_connected', 0)}")
                    print(f"Tareas pendientes: {stats.get('pending_tasks', 0)}")
                continue

            parts = user_input.split()
            command = parts[0].lower()

            if command == "submit":
                if len(parts) < 2:
                    print("Usage: submit <operation> <arg1> <arg2> ...")
                    continue
                operation = parts[1]
                args = parts[2:]

                converted_args = []
                for arg in args:
                    try:
                        converted_args.append(int(arg))
                    except ValueError:
                        try:
                            converted_args.append(float(arg))
                        except ValueError:
                            converted_args.append(arg)

                task_id = client.submit_task(operation, converted_args)
                if task_id:
                    print(f"Tarea ID: {task_id}")

            elif command == "status":
                if len(parts) < 2:
                    print("Usage: status <task_id>")
                    continue
                task_id = parts[1]
                task = client.get_task_status(task_id)
                if task:
                    print(f"Task {task_id}:")
                    print(f"  Status: {task['status']}")
                    print(f"  Result: {task.get('result', 'N/A')}")

            elif command == "wait":
                if len(parts) < 2:
                    print("Usage: wait <task_id>")
                    continue
                task_id = parts[1]
                task = client.wait_for_result(task_id)
                if task:
                    print(f"Result: {task.get('result', 'N/A')}")

            else:
                print(f"Comando desconocido: {command}")

        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.error(f"Error: {e}")


def main():
    server_host = sys.argv[1] if len(sys.argv) > 1 else "localhost"
    server_port = int(sys.argv[2]) if len(sys.argv) > 2 else 5000

    client = DistributedTaskClient(server_host, server_port)

    try:
        client.connect()

        if len(sys.argv) > 3:
            operation = sys.argv[3]
            args = []
            for arg in sys.argv[4:]:
                try:
                    args.append(int(arg))
                except ValueError:
                    try:
                        args.append(float(arg))
                    except ValueError:
                        args.append(arg)

            print(f"Submitting task: {operation} {args}")
            result = client.submit_and_wait(operation, args)
            if result:
                print(f"\nResult: {result['result']}")
        else:
            interactive_mode(client)

    except KeyboardInterrupt:
        logger.info("Client interrupted")
    except Exception as e:
        logger.error(f"Client error: {e}")
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
