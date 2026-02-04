import download_manager

if __name__ == "__main__":
    DM = download_manager.DownloadManager(3)
    DM.prepare()
    DM.add_url("http://ipv4.download.thinkbroadband.com/100MB.zip")
    DM.add_url("http://ipv4.download.thinkbroadband.com/10MB.zip")
    DM.add_url("http://ipv4.download.thinkbroadband.com/20MB.zip")
    DM.add_url("http://speedtest.tele2.net/0MB.zip")
    DM.add_url("http://ipv4.download.thinkbroadband.com/5MB.zip")
    DM.add_url("https://httpstat.us/200?sleep=5000")
    DM.add_url("http://ipv4.download.thinkbroadband.com/50MB.zip")
    DM.add_url("http://speedtest.tele2.net/0MB.zip")
    DM.process_start()
