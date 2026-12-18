"""Launch the Java-owned workbench; Python does not own its lifecycle."""
import webbrowser
from fqdb.service.client import Client

def run(*, data_dir=None, open_browser=True, port=0, url_only=False, background=False):
    endpoint = Client(data_dir).ensure(port=port)
    url = endpoint["url"] + "/"
    print(url, flush=True)
    if open_browser and not url_only:
        webbrowser.open(url)
    return url
