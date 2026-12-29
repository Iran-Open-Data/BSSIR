import logging
import platform
import tempfile
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import requests

from .. import library_files
from ..metadata_reader import defaults


def download(url: str, path: Path) -> None:
    """Download a file from any website.

    An error may leave a part of the file, so give a temporary path, such as the
    one from ``LocalStorage.create``. For files on the mirrors, use
    `library_files` instead, which also checks the content.

    Raises
    ------
    requests.exceptions.RequestException
        If the website gives an error, cannot be reached, or stops halfway.
    """
    logging.info(f"Downloading {url}")
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with path.open("wb") as file:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                file.write(chunk)
        size = response.headers.get("Content-Length")
        # Before decompression, if the website sent it compressed
        if size is not None and response.raw.tell() != int(size):
            raise requests.exceptions.ConnectionError(
                f"The connection closed too early: {url}"
            )


def download_7zip():
    """
    Download the appropriate version of 7-Zip for the current operating system
    and architecture, and extract it to the root directory.

    """
    print(
        f"Downloading 7-Zip for {platform.system()} with "
        f"{platform.architecture()[0]} architecture"
    )
    file_name = f"{platform.system()}-{platform.architecture()[0]}.zip"
    content = library_files.get_remote(defaults).read(f"7-Zip/{file_name}")
    with ZipFile(BytesIO(content)) as zip_file:
        zip_file.extractall(defaults.root_dir)

    with open(defaults.root_dir.joinpath("7-Zip/.gitignore"), mode="w") as file:
        file.write("# This file created automatically by BSSIR\n*\n")

    if platform.system() == "Linux":
        defaults.root_dir.joinpath("7-Zip", "7zz").chmod(0o771)


def download_map(
    map_name: str, source: str, *, map_metadata: dict, maps_directory: Path
) -> None:
    url = map_metadata[map_name][f"{source}_link"]
    path = maps_directory.joinpath(map_name)
    path.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(prefix="bssir-") as folder:
        file_path = Path(folder, "map.zip")
        download(url, file_path)
        with ZipFile(file_path) as zip_file:
            zip_file.extractall(path)
