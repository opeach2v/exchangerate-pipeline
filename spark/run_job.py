import fcntl
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def run_spark_job():
    with open('/opt/spark/state/exchange-rate.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        subprocess.run([
            '/opt/spark/bin/spark-submit',
            '--master', 'spark://spark-master:7077',
            '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2',
            '--conf', 'spark.jars.ivy=/opt/spark/state/ivy',
            '/opt/spark/project/spark/spark_stream.py',
        ], check=True, timeout=1500)


class SparkJobHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != '/run':
            self.send_error(404)
            return

        try:
            run_spark_job()
        except BlockingIOError:
            self.send_error(409, 'Spark job already running')
        except (OSError, subprocess.SubprocessError) as error:
            self.log_error('Spark job failed: %s', error)
            self.send_error(502, 'Spark job failed. Check spark-runner logs.')
        else:
            self.send_response(204)
            self.end_headers()


if __name__ == '__main__':
    if sys.argv[1:] == ['--serve']:
        ThreadingHTTPServer(('0.0.0.0', 8082), SparkJobHandler).serve_forever()
    else:
        run_spark_job()
