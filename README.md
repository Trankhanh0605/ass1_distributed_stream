# Quickstart Guide
**Assume that you are using venv as the project default vitual environment, you can use conda if you like**
### Prerequisites & Installation
Python 3.10+ (or Python 3.9+) is recommended.

```bash
# Clone or navigate to the project directory
cd ass1_distributed_stream
```

## A. For macOS
Recommended: Running this project in virtual environments.
```bash
python3 -m venv venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the server 
**Note: Although password is optional but following the assignment convention, we assume that start up this project always need a password**
#### 2.1. If you want to test on only one device (localhost):
```bash
python3 run_server.py --room-password your_password
```

#### 2.2. If you want to test on multiple devices (different devices on the same network):
```bash
# change the IP_ADDRESS to 0.0.0.0 for easy test on multiple devices (recommended)
python3 run_server.py --host [IP_ADDRESS] --room-password your_password 
```


### 3. Run the client (GUI)
```bash
.venv/bin/python3 run_client.py
```
After that, customize the GUI with proper information. You may need to know the host IP when using multiple devices. 

For example, I'm started the project server on my Mac, then my friend want to connect to my project server, they need to know my Mac's IP address.

To do that, in macOS, open terminal and run `ipconfig getifaddr en0` to find the host IP. Then, you can use this IP address to connect to the server.

---

# B. For Windows

## 1. Install Python 3.10+
   [python.org](https://www.python.org/downloads/)

## 2. Create Virtual Environment
   ```bash
   python -m venv venv
   ```

## 3. Activate Virtual Environment
   ```bash
   .\.venv\Scripts\activate
   ```

## 4. Install Dependencies
   ```bash
   pip install -r requirements.txt
   ```

## 5. Run the server 
**Note: Although password is optional but following the assignment convention, we assume that start up this project always need a password**
### 5.1. If you want to test on only one device (localhost):
```bash
python run_server.py --room-password your_password
```

### 5.2. If you want to test on multiple devices (different devices on the same network):
```bash
# change the IP_ADDRESS to 0.0.0.0 for easy test on multiple devices (recommended)
python run_server.py --host [IP_ADDRESS] --room-password your_password 
```

6. Run the client (GUI)
```bash
.\venv\Scripts\python.exe run_client.py
```
After that, customize the GUI with proper information. The host IP of window can be shown in the setting, wifi and connection section
