
### Cache preprocessing in a PyTorch `Dataset`

Decoding and transforming images in `__getitem__` repeats the same work every epoch. Instead, save each preprocessed tensor in a shelve the first time. Later epochs read it from the cache, all DataLoader workers share one file, and if training crashes, the rerun only preprocesses what's missing. PyTorch is only needed by this example, not by sqlite-store.

**Before:** every image is decoded and preprocessed again on every epoch.

```python
import csv

import torch
from torch.utils.data import Dataset
from torchvision.io import read_image
from torchvision.transforms import v2

transform = v2.Compose([v2.Resize((224, 224), antialias=True), v2.ToDtype(torch.float32, scale=True)])


class CustomImageDataset(Dataset):
    def __init__(self):
        with open("labels.csv", newline="") as f:
            self.img_labels = [(name, int(label)) for name, label in csv.reader(f)]

    def __len__(self):
        return len(self.img_labels)

    def __getitem__(self, idx):
        name, label = self.img_labels[idx]
        return transform(read_image(f"images/{name}")), label  # decode and preprocess, every epoch
```

**After:** each image is preprocessed once, then read from `preprocessed.db`.

```python
import csv

import torch
from torch.utils.data import DataLoader, Dataset
from torchvision.io import read_image
from torchvision.transforms import v2

from sqlite_shelve import Connection

transform = v2.Compose([v2.Resize((224, 224), antialias=True), v2.ToDtype(torch.float32, scale=True)])


class CustomImageDataset(Dataset):
    def __init__(self):
        with open("labels.csv", newline="") as f:
            self.img_labels = [(name, int(label)) for name, label in csv.reader(f)]
        self.conn = self.cache = None  # opened lazily, once in each DataLoader worker

    def __getstate__(self):  # workers get a copy without the open connection
        return {**self.__dict__, "conn": None, "cache": None}

    def __len__(self):
        return len(self.img_labels)

    def __getitem__(self, idx):
        name, label = self.img_labels[idx]
        if self.cache is None:
            self.conn = Connection("preprocessed.db", timeout=60)  # workers share one file
            self.cache = self.conn.shelve("images")
        if name not in self.cache:
            self.cache[name] = transform(read_image(f"images/{name}"))  # preprocess once
            self.conn.flush()  # saved now: survives a crash, visible to other workers
        return self.cache[name], label


if __name__ == "__main__":  # needed for DataLoader workers on Windows and macOS
    loader = DataLoader(CustomImageDataset(), batch_size=4, num_workers=2)
    for epoch in range(3):
        for images, labels in loader:  # epoch 1 preprocesses; later epochs, and reruns, read the cache
            pass                       # train here
    print(images.shape, images.dtype)  # torch.Size([4, 3, 224, 224]) torch.float32
```

The cache is keyed by file name, so delete `preprocessed.db` after changing the transform. Apply random augmentations after reading from the cache, or every epoch gets the same one.
