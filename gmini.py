import time
import requests
from multiprocessing import Process, Queue, freeze_support


# --- TŘÍDA DĚLNÍK ---
# Dědíme od Process -> Třída se sama umí spustit jako proces
class DownloadWorker(Process):
    def __init__(self, worker_id, task_queue, status_queue):
        super().__init__()  # Nutné zavolat konstruktor rodiče
        self.worker_id = worker_id
        self.task_queue = task_queue
        self.status_queue = status_queue
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0"
        }

    # Metoda run() se automaticky zavolá, když dáš .start()
    def run(self):
        while True:
            try:
                url = self.task_queue.get()
                if url == "STOP":
                    break

                self._download_file(url)  # Voláme privátní metodu pro stahování

            except Exception as e:
                self.status_queue.put(('ERROR', self.worker_id, str(e)))

        self.status_queue.put(('DONE', self.worker_id, None))

    # Logiku stahování schováme do metody uvnitř třídy
    def _download_file(self, url):
        resp = requests.get(url, headers=self.headers, stream=True)
        resp.raise_for_status()
        total_size = int(resp.headers.get('content-length', 0))

        self.status_queue.put(('INIT', self.worker_id, total_size))

        filename = f"file_{self.worker_id}_{int(time.time())}.zip"
        with open(filename, 'wb') as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
                    self.status_queue.put(('UPDATE', self.worker_id, len(chunk)))


# --- TŘÍDA MANAŽER ---
class DownloadManager:
    def __init__(self, num_workers=2):
        self.num_workers = num_workers
        self.task_queue = Queue()
        self.status_queue = Queue()
        self.workers = []

    def start(self):
        print(f"🚀 Startuji {self.num_workers} workerů...")
        for i in range(self.num_workers):
            # Tady vytváříme instance naší nové třídy
            worker = DownloadWorker(i, self.task_queue, self.status_queue)
            worker.start()
            self.workers.append(worker)

    def add_url(self, url):
        self.task_queue.put(url)

    def wait_and_print(self):
        # ... sem bys dal tu logiku s TQDM a while loopem ...
        # (zkráceno pro přehlednost)

        # Poslat STOP signály
        for _ in range(self.num_workers):
            self.task_queue.put("STOP")

        for w in self.workers:
            w.join()


# --- POUŽITÍ ---
if __name__ == "__main__":
    freeze_support()

    manager = DownloadManager(num_workers=2)
    manager.start()

    manager.add_url("http://speedtest.tele2.net/10MB.zip")
    manager.add_url("http://speedtest.tele2.net/5MB.zip")

    manager.wait_and_print()  # Tady by se spustil ten UI loop