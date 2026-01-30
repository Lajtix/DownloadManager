import os
import time
import multiprocessing
from multiprocessing import Process
import requests
def worker_func(name, q):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    while True:
        url = q.get()
        if url == "STOP":
            break
        resp = requests.get(url, headers=headers)
        resp.raise_for_status()
        filename = f"downloaded_{name}_{int(time.time())}.png"
        with open(filename, 'wb') as f:
            f.write(resp.content)
    print(f"Process {name} is done.")

if __name__ == "__main__":
    q = multiprocessing.Queue()

    w1 = Process(target=worker_func, args=('w1',q))
    w2 = Process(target=worker_func, args=('w2',q))


    w1.start()
    w2.start()

    q.put("https://upload.wikimedia.org/wikipedia/commons/thumb/c/c1/"
          "Google_%22G%22_logo.svg/500px-Google_%22G%22_logo.svg.png")
    q.put("https://upload.wikimedia.org/wikipedia/commons/thumb/c/c1/"
          "Google_%22G%22_logo.svg/500px-Google_%22G%22_logo.svg.png")

    q.put("STOP")
    q.put("STOP")
    w1.join()
    w2.join()

    print("Workers are done!")
