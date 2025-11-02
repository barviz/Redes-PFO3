import subprocess
import time
import sys
import os
import threading
import signal
from client import DistributedTaskClient

GREEN = '\033[92m'
BLUE = '\033[94m'
YELLOW = '\033[93m'
RED = '\033[91m'
RESET = '\033[0m'


def print_step(step: str):
    print(f"{BLUE}[*] {step}{RESET}")


def print_success(msg: str):
    print(f"{GREEN}[✓] {msg}{RESET}")


def print_error(msg: str):
    print(f"{RED}[✗] {msg}{RESET}")


def print_info(msg: str):
    print(f"{YELLOW}[i] {msg}{RESET}")


class ProcessManager:
    def __init__(self):
        self.processes = []

    def start_process(self, cmd: list, name: str) -> subprocess.Popen:
        print_step(f"Starting {name}...")
        try:
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
            self.processes.append(process)
            print_success(f"{name} started (PID: {process.pid})")
            return process
        except Exception as e:
            print_error(f"No se pudo iniciar {name}: {e}")
            return None

    def stop_all(self):
        """Detener todos los procesos"""
        print_step("Deteniendo todos los procesos...")
        for process in self.processes:
            try:
                process.terminate()
                process.wait(timeout=2)
            except:
                process.kill()
        print_success("Todos los procesos se detuvieron")

    def cleanup(self):
        """Limpiar todos los procesos"""
        for process in self.processes:
            try:
                process.kill()
            except:
                pass


def run_tests():
    manager = ProcessManager()

    try:
        # Iniciar servidor
        server_process = manager.start_process(
            [sys.executable, "server.py"],
            "Server"
        )

        if server_process is None:
            return

        time.sleep(2)  # Espera a que el servidor se inicie

        # Iniciar workers
        num_workers = 3
        workers = []
        for i in range(num_workers):
            worker = manager.start_process(
                [sys.executable, "worker.py", "localhost", "5000"],
                f"Worker {i+1}"
            )
            if worker:
                workers.append(worker)
            time.sleep(0.5)

        time.sleep(1)  # Espera a que los workers se conecten

        # Ejecutar tests
        print_step("Ejecución de tests...")
        test_distributed_system()

        print_success("Todos los tests completados!")

    except KeyboardInterrupt:
        print_info("Test interrupido por usuario")
    except Exception as e:
        print_error(f"Test error: {e}")
    finally:
        manager.stop_all()


def test_distributed_system():
    """Test sistema distribuido con múltiples tareas"""
    client = DistributedTaskClient("localhost", 5000)

    try:
        client.connect()
        print_success("Cliente conectado a servidor")

        # Test 1: Consulta las estadísticas del servidor
        print_step("Test 1: Estadísticas del servidor")
        stats = client.get_server_stats()
        if stats:
            print_info(f"Workers conectados: {stats.get('workers_connected', 0)}")
            print_info(f"Tareas pendientes: {stats.get('pending_tasks', 0)}")
            print_success("Estadísticas recuperadas exitosamente")

        # Test 2: Enviar varias tareas
        print_step("Test 2: Enviar varias tareas")
        test_cases = [
            ("add", [5, 3]),
            ("multiply", [4, 7]),
            ("power", [2, 8]),
            ("factorial", [5]),
            ("fibonacci", [10]),
            ("string_reverse", ["Hello"]),
            ("list_sum", [[1, 2, 3, 4, 5]]),
        ]

        task_ids = []
        for operation, args in test_cases:
            task_id = client.submit_task(operation, args)
            if task_id:
                task_ids.append((task_id, operation, args))
                print_info(f"Enviado: {operation} {args} -> Tarea ID: {task_id}")
            time.sleep(0.1)

        print_success(f"Enviado {len(task_ids)} tareas")

        # Test 3: Wait for results
        print_step("Test 3: Waiting for results")
        results = []
        for task_id, operation, args in task_ids:
            result = client.wait_for_result(task_id, max_wait=60)
            if result:
                results.append((operation, args, result['result'], result['status']))
                print_info(f"{operation} {args} = {result['result']} ({result['status']})")
            time.sleep(0.1)

        print_success(f"Resultados {len(results)} recibidos")

        # Test 4: Mostrar resumen de resultados
        print_step("Test 4: Resumen de resultados")
        print("\nResultados de la tarea")
        print("-" * 70)
        for operation, args, result, status in results:
            status_symbol = "✓" if status == "completed" else "✗"
            print(f"{status_symbol} {operation:20s} {str(args):30s} = {result}")
        print("-" * 70)

        # Test 5: Manejo de errores de prueba
        print_step("Test 5: Manejo de errores")
        error_task_id = client.submit_task("divide", [10, 0])
        if error_task_id:
            error_result = client.wait_for_result(error_task_id, max_wait=30)
            if error_result and error_result['status'] == 'failed':
                print_success(f"El manejo de errores funciona correctamente: {error_result['result']}")

        client.disconnect()

    except Exception as e:
        print_error(f"Test error: {e}")
        client.disconnect()


if __name__ == "__main__":
    print(f"\n{GREEN}{'='*70}")
    print(f"Sistema de tareas distribuidas - Conjunto de tests")
    print(f"{'='*70}{RESET}\n")

    run_tests()

    print(f"\n{GREEN}{'='*70}")
    print(f"Testing completado!")
    print(f"{'='*70}{RESET}\n")
