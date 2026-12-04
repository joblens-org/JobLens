#   Copyright 2026 - 2026 wzycc
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
import json
import logging
import socket
import time
from contextlib import contextmanager
from typing import Any, Optional, List

logger = logging.getLogger(__name__)

class RPCError(Exception):
    """RPC调用异常"""
    pass

class RPCDeadlineExceeded(RPCError):
    """The RPC exceeded its absolute deadline; its result is unknown."""


class RPCClient:
    """Each call owns one connection; the client can be shared by request threads."""

    def __init__(self, socket_path: str = "/tmp/JobLens/rpc.sock", timeout: float = 5.0):
        self.socket_path = socket_path
        self.timeout = timeout

    @staticmethod
    def _remaining(deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RPCDeadlineExceeded("RPC deadline exceeded")
        return remaining

    @contextmanager
    def _connection(self, deadline: float):
        self._remaining(deadline)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            try:
                sock.settimeout(self._remaining(deadline))
                sock.connect(self.socket_path)
            except FileNotFoundError as e:
                raise RPCError(f"Socket file not found: {self.socket_path}") from e
            except socket.timeout as e:
                raise RPCDeadlineExceeded("RPC deadline exceeded") from e
            except OSError as e:
                raise RPCError(f"Failed to connect to RPC server: {e}") from e
            yield sock

    def check_connection(self) -> None:
        """Probe Core at startup without retaining the connection."""
        with self._connection(time.monotonic() + self.timeout):
            pass

    def call(self, method: str, params: Any = None, *, deadline: Optional[float] = None) -> Any:
        """Use one monotonic deadline for connect, send and the EOF-delimited reply."""
        call_deadline = time.monotonic() + self.timeout
        if deadline is not None:
            call_deadline = min(call_deadline, deadline)
        request = {"method": method, "params": params if params is not None else {}}

        try:
            request_data = json.dumps(request).encode("utf-8")
            logger.debug("RPC request: method=%s, size=%d", method, len(request_data))
            with self._connection(call_deadline) as sock:
                sock.settimeout(self._remaining(call_deadline))
                sock.sendall(request_data)
                sock.shutdown(socket.SHUT_WR)

                chunks = bytearray()
                while True:
                    sock.settimeout(self._remaining(call_deadline))
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    chunks.extend(chunk)

            self._remaining(call_deadline)
            if not chunks:
                raise RPCError("Empty response from server")
            response = json.loads(chunks.decode("utf-8"))
        except socket.timeout as e:
            # A valid-looking JSON prefix is not a reply until Core closes its
            # write end. Never replay a timed-out request; Core may have acted.
            raise RPCDeadlineExceeded("RPC deadline exceeded") from e
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise RPCError(f"Invalid JSON response: {e}") from e
        except (OSError, TypeError, ValueError) as e:
            raise RPCError(f"RPC call failed: {e}") from e

        if (isinstance(response, list) and len(response) == 2
                and response[0] == "error" and isinstance(response[1], str)):
            raise RPCError(response[1])
        return response

    def health_check(self) -> bool:
        """检查服务健康状态"""
        try:
            start_time = time.time()
            result = self.call("health")
            print('call use time: ',time.time()-start_time)
            return result.get("status") == "healthy"
        except:
            return False
    
    def get_function_list(self) -> List[str]:
        """获取可用的函数列表"""
        try:
            result = self.call("func_list")
            # 从响应中提取函数列表
            if isinstance(result, dict) and "functions" in result:
                return result["functions"]
            else:
                return result
        except RPCError:
            raise
        except Exception as e:
            raise RPCError(f"Failed to get function list: {e}")


# 专门为C++服务端设计的客户端
class JoblensRPCClient:
    """
    专门为C++ RPC服务端设计的客户端封装
    """
    
    def __init__(self, socket_path: str = "/tmp/JobLens/rpc.sock"):
        self.client = RPCClient(socket_path)
        
    def health_check(self) -> bool:
        """健康检查"""
        return self.client.health_check()
    
    def get_functions(self) -> List[str]:
        """获取函数列表"""
        return self.client.get_function_list()
    
    def echo(self, message: str) -> str:
        """调用echo方法（如果服务端有的话）"""
        result = self.client.call("echo", message)

    def list_jobs(self) -> List[dict]:
        """列出所有Job"""
        return self.client.call("jobs/list", {"limit": 1000})
    
    def get_job(self, job_id: int) -> dict:
        """获取指定内部 ID 的 Job 资源"""
        return self.client.call("jobs/get", {"JobID": str(job_id)})
    
    def metrics_report(self, metric_data: dict) -> bool:
        """上报指标数据"""
        result = self.client.call("prmxs_writer/metrics", metric_data)
        return result


if __name__ == "__main__":
    # 测试新功能
    try:
        client = JoblensRPCClient()
        
        # 健康检查
        if client.health_check():
            print("✓ Service is healthy")
        else:
            print("✗ Service is not healthy")
        # 健康检查
        if client.health_check():
            print("✓ Service is healthy")
        else:
            print("✗ Service is not healthy")
        
        # 获取函数列表
        functions = client.get_functions()
        print(f"Available functions: {functions}")
        client.client.call("CollectorRegistry/CollectorsPerfCount")
        client.client.call("WriterManager/WriterPerfCount")
        # client.client.call("jobs/upsert", {
        #     "opt": "add",
        #     "type": "job.common",
        #     "JobID": 12345,
        #     "JobPIDs": [1],
        #     "Lens": ["cpumem_collector"]
        # })

        # client.client.call("jobs/upsert", {
        #     "opt": "add",
        #     "type": "job.common",
        #     "JobID": 54321,
        #     "JobPIDs": [5],
        #     "Lens": ["cpumem_collector"]
        # })

        # print(client.client.call("jobs/list", {"limit": 10}))
    except RPCError as e:
        print(f"RPC Error: {e}")
    except Exception as e:
        print(f"Unexpected error: {e}")
