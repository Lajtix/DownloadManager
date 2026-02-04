from multiprocessing import Process, Queue
from urllib.parse import urlparse, unquote
from tqdm import tqdm
import glob
import requests
import os
import time
class DownloadWorker(Process):
    def __init__(self, worker_id, task_q, status_q):
        super().__init__()
        self.worker_id = worker_id
        self.task_q = task_q
        self.status_q = status_q
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }

    def run(self):
        error_counter = 0
        while True:
            try:
                url = self.task_q.get()
                if url == "STOP":
                    break

                self.download_file(url)

            except Exception as e:
                self.status_q.put(("ERROR", self.worker_id, str(e), None))
                break

        self.status_q.put(("DONE", self.worker_id, None, None))

    def download_file(self, url):
        attempt = 0
        max_retries = 3
        downloaded = False

        url_filename = os.path.basename(url)
        search_pattern = os.path.join("downloads", f"*{url_filename}")
        resume_byte_pos = 0
        file_mode = "wb"

        found_files = glob.glob(search_pattern)

        if found_files:
            final_path = found_files[0]
            resume_byte_pos = os.path.getsize(final_path)
            #print("gg")
            if resume_byte_pos > 0:
                self.headers['Range'] = f"bytes={resume_byte_pos}-"
                file_mode = 'ab'
        else:
            new_filename = f"{self.worker_id}_{url_filename}"
            final_path = os.path.join("downloads", new_filename)


        try:
            self.headers['Range'] = f"bytes=0-"
            head_resp = requests.head(url, headers=self.headers)
            remote_size = int(head_resp.headers.get('content-length', 0))
            if remote_size > 0 and resume_byte_pos == remote_size:
                return 0
            else:
                self.headers['Range'] = f"bytes={resume_byte_pos}-"
        except Exception as e:
            print(f"[Worker {self.worker_id}] HEAD failed, falling back to GET. Error: {e}")
        while attempt < max_retries and not downloaded:
            try:
                resp = requests.get(url, headers=self.headers, stream=True)
                resp.raise_for_status()
                total_resp_size = int(resp.headers.get('content-length', 0))

                if total_resp_size  > 0 and resume_byte_pos == total_resp_size :
                    return 0
                #print(f"TOtal resp size: {total_resp_size}")
                total_size = None
                if resp.status_code == 200:
                    #print("UJO")
                    resume_byte_pos = 0
                    file_mode = "wb"
                    total_size = total_resp_size
                elif resp.status_code == 206:
                    #print("ANGREST")
                    file_mode = "ab"
                    total_size = resume_byte_pos + total_resp_size



                self.status_q.put(("INIT", self.worker_id, total_size, resume_byte_pos))
                #print(f"FILENAME: {filename}")
                #print("ROJAL")
                with open(f"{final_path}", file_mode) as f:
                    #print("AJALA")
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            self.status_q.put(("UPDATE", self.worker_id, len(chunk), None))
                downloaded = True

            except Exception as e:
                attempt += 1
                msg = f"Err ({attempt}/{max_retries}): {e} Waiting...."
                self.status_q.put(("LOG", self.worker_id, msg, None))

                if attempt == max_retries:
                    self.status_q.put(("ERROR", self.worker_id, "CLOSED", None))
                else:
                    time.sleep(2)

class DownloadManager:
    def __init__(self, num_workers):
        self.task_q = Queue()
        self.status_q = Queue()
        self.NUM_WORKERS = num_workers
        self.workers_list = []

    def prepare(self):
        for worker_id in range(self.NUM_WORKERS):
            worker = DownloadWorker(worker_id, self.task_q, self.status_q)
            worker.start()
            self.workers_list.append(worker)
    def add_url(self, url):
        self.task_q.put(url)

    def process_start(self):
        for worker in range(self.NUM_WORKERS):
            self.task_q.put("STOP")

        bars = [tqdm(
            total=0,
            unit='B',
            unit_scale=True,
            desc=f"Worker {i}",
            position=i,
            ncols=120,
            leave=True
        ) for i in range(self.NUM_WORKERS)]

        finished_workers_count = 0

        while finished_workers_count < self.NUM_WORKERS:
            try:
                msg_type, worker_id, data, resume_byte_pos = self.status_q.get()
                bar = bars[worker_id]
            except Exception as e:
                print(f"msg: {msg_type}\n id:{worker_id}\n data:{data}\n pos:{resume_byte_pos}\n error:{e}")

            try:
                if msg_type == "INIT":
                    bar.reset(total=data)
                    bar.update(resume_byte_pos)
                    bar.set_description(f"Worker {worker_id} downloading....")
                elif msg_type == "UPDATE":
                    bar.update(data)
                elif msg_type == "DONE":
                    bar.set_description(f"Worker {worker_id} (DONE)")
                    bar.refresh()
                    finished_workers_count += 1
                elif msg_type == "ERROR":
                    bar.set_description(f"Worker {worker_id} !ERROR! {data})")
                    #bar.refresh()
                    #finished_workers_count += 1
                elif msg_type == "LOG":
                    bar.set_description(f"Worker {worker_id} #LOG# {data}")
                    bar.refresh()
            except Exception as e:
                pass

        for bar in bars:
            bar.close()

        for worker in self.workers_list:
            worker.join()

        print("\nWorkers are done!")




