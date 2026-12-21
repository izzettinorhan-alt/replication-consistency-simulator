# Installation and first experiment

Use Python 3.12 on Linux. No third-party Python packages are needed.
Download and extract the release source ZIP, then open a terminal in the
directory containing replication.py and the test modules. Run:

```sh
python3 --version
python3 -m unittest discover -v
python3 replication.py
python3 -m unittest test_prefix_replay -v
```

The process tests create temporary files and use loopback TCP ports. They
require permission to launch local Python processes and bind ephemeral local
ports. No external servers, cloud credentials, or Docker are required.
On restricted platforms these experiments may fail to execute; do not
interpret a sandbox denial as a replication property.
