import socket
import threading
import json
import logging
from queue import Queue
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional
import uuid

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class Task:
    id: str
    operation: str
    args: list
    status: str = "pendiente"
    result: Optional[str] = None

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_dict(data):
        return Task(**data)


class TaskQueue:
    def __init__(self):
        self.queue = Queue()
        self.tasks: Dict[str, Task] = {}
        self.lock = threading.Lock()

    def add_task(self, task: Task):
        with self.lock:
            self.tasks[task.id] = task
            self.queue.put(task)
            logger.info(f"Tarea {task.id} agregada a la cola")

    def get_task(self) -> Optional[Task]:
        try:
            return self.queue.get(timeout=1)
        except:
            return None

    def update_task_status(self, task_id: str, status: str, result: Optional[str] = None):
        with self.lock:
            if task_id in self.tasks:
                self.tasks[task_id].status = status
                if result is not None:
                    self.tasks[task_id].result = result
                logger.info(f"Tarea {task_id} status: {status}")

    def get_task_status(self, task_id: str) -> Optional[Task]:
        with self.lock:
            return self.tasks.get(task_id)


class WorkerManager:
    def __init__(self):
        self.workers: Dict[str, socket.socket] = {}
        self.worker_lock = threading.Lock()
        self.available_workers = Queue()

    def register_worker(self, worker_id: str, client_socket: socket.socket):
        with self.worker_lock:
            self.workers[worker_id] = client_socket
            self.available_workers.put(worker_id)
            logger.info(f"Worker {worker_id} registrado. Total workers: {len(self.workers)}")

    def unregister_worker(self, worker_id: str):
        with self.worker_lock:
            if worker_id in self.workers:
                del self.workers[worker_id]
                logger.info(f"Worker {worker_id} no registrado. Total workers: {len(self.workers)}")

    def get_available_worker(self) -> Optional[str]:
        try:
            return self.available_workers.get(timeout=1)
        except:
            return None

    def return_worker(self, worker_id: str):
        self.available_workers.put(worker_id)

    def get_worker_socket(self, worker_id: str) -> Optional[socket.socket]:
        with self.worker_lock:
            return self.workers.get(worker_id)

    def get_worker_count(self) -> int:
        with self.worker_lock:
            return len(self.workers)


class DistributedTaskServer:
    """Servidor principal que gestiona tareas y workers"""

    def __init__(self, host: str = "localhost", port: int = 5000):
        self.host = host
        self.port = port
        self.server_socket = None
        self.task_queue = TaskQueue()
        self.worker_manager = WorkerManager()
        self.running = False
        self.dispatcher_thread = None

    def start(self):
        """Iniciar servidor"""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(5)
        self.running = True

        logger.info(f"El servidor inició en {self.host}:{self.port}")

        # Iniciar el dispatcher thread
        self.dispatcher_thread = threading.Thread(target=self._dispatch_tasks, daemon=True)
        self.dispatcher_thread.start()

        # Aceptar conecciones
        while self.running:
            try:
                client_socket, address = self.server_socket.accept()
                logger.info(f"Conexion desde {address}")
                client_thread = threading.Thread(
                    target=self._handle_client,
                    args=(client_socket, address),
                    daemon=True
                )
                client_thread.start()
            except KeyboardInterrupt:
                self.stop()

    def stop(self):
        """Detener el servidor"""
        self.running = False
        if self.server_socket:
            self.server_socket.close()
        logger.info("Servidor detenido")

    def _handle_client(self, client_socket: socket.socket, address: tuple):
        """Handle de conexiones de clientes individuales"""
        try:
            # Primero debe recibir el tipo de cliente
            client_socket.settimeout(5.0)
            client_type = client_socket.recv(1024).decode('utf-8').strip()
            client_socket.settimeout(None)

            if client_type == "WORKER":
                self._handle_worker(client_socket, address)
            elif client_type == "CLIENT":
                self._handle_task_client(client_socket, address)
            else:
                logger.warning(f"Tipo de cliente desconocido: {client_type}")
                client_socket.close()
        except socket.timeout:
            logger.error(f"Tiempo de espera agotado para el tipo de cliente {address}")
            client_socket.close()
        except Exception as e:
            logger.error(f"Error al manejar el cliente: {e}")
            client_socket.close()

    def _handle_worker(self, worker_socket: socket.socket, address: tuple):
        """Handle de coenxiones de worker"""
        worker_id = str(uuid.uuid4())[:8]
        self.worker_manager.register_worker(worker_id, worker_socket)

        try:
            while self.running:
                # Espera tarea
                task = self.task_queue.get_task()
                if task is None:
                    continue

                # Enviar tarea al trabajador
                self.task_queue.update_task_status(task.id, "running")
                worker_socket.send(json.dumps(task.to_dict()).encode('utf-8'))

                # Recibir resultado
                result_data = worker_socket.recv(4096).decode('utf-8')
                result = json.loads(result_data)

                # Actualizar el estado de la tarea
                self.task_queue.update_task_status(
                    result['task_id'],
                    result['status'],
                    result.get('result')
                )

                # Devolver el worker al pool dsiponible
                self.worker_manager.return_worker(worker_id)

        except Exception as e:
            logger.error(f"Worker {worker_id} error: {e}")
        finally:
            self.worker_manager.unregister_worker(worker_id)
            worker_socket.close()

    def _handle_task_client(self, client_socket: socket.socket, address: tuple):
        """Gestionar las conexiones de los clientes para el envío de tareas y la comprobación del estado"""
        try:
            while self.running:
                request_data = client_socket.recv(4096).decode('utf-8')
                if not request_data:
                    break

                request = json.loads(request_data)
                response = self._process_client_request(request)

                client_socket.send(json.dumps(response).encode('utf-8'))
        except Exception as e:
            logger.error(f"Client error: {e}")
        finally:
            client_socket.close()

    def _process_client_request(self, request: dict) -> dict:
        """Procesar solicitudes de clientes"""
        cmd = request.get('command')

        if cmd == "submit_task":
            task_id = str(uuid.uuid4())
            task = Task(
                id=task_id,
                operation=request['operation'],
                args=request['args'],
                status="pendiente"
            )
            self.task_queue.add_task(task)
            return {"status": "success", "task_id": task_id}

        elif cmd == "get_status":
            task_id = request['task_id']
            task = self.task_queue.get_task_status(task_id)
            if task:
                return {"status": "success", "task": task.to_dict()}
            else:
                return {"status": "error", "message": "Task not found"}

        elif cmd == "get_stats":
            return {
                "status": "success",
                "workers_connected": self.worker_manager.get_worker_count(),
                "pending_tasks": self.task_queue.queue.qsize()
            }

        else:
            return {"status": "error", "message": "Unknown command"}

    def _dispatch_tasks(self):
        """Dispatcher thread - supervisa la cola de tareas"""
        while self.running:
            available_worker = self.worker_manager.get_available_worker()
            if available_worker:
                self.worker_manager.return_worker(available_worker)
            threading.Event().wait(1)


if __name__ == "__main__":
    server = DistributedTaskServer(host="0.0.0.0", port=5000)
    server.start()
