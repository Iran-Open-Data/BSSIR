"""Short ways to move files between a storage and a folder of a test."""
from bssir.storage import LocalStorage


def push(storage, folder, keys=None, **options):
    local = LocalStorage(folder)
    return local.push(storage, local.list() if keys is None else keys, **options)


def pull(storage, folder, keys=None, **options):
    folder.mkdir(exist_ok=True)
    keys = storage.list() if keys is None else keys
    return LocalStorage(folder).pull(storage, keys, **options)


def compare(storage, folder, keys=None):
    return LocalStorage(folder).compare(storage, keys)
