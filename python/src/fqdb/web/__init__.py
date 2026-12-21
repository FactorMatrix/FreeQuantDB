"""Launch the Java-owned workbench; Python does not own its lifecycle."""
import webbrowser
from fqdb.service.client import Client

def run(*, data_dir=None, open_browser=True, port=0, url_only=False, background=False):
    url = Client(data_dir).start_gateway(port=port, persistent=background)
    print(url, flush=True)
    if open_browser and not url_only:
        webbrowser.open(url)
    return url
