import os
import json
import time
import threading
import requests
from config import STORAGE_PATH, NODES, REPLICATION_FACTOR

class QueueManager:
    def __init__(self, node_id):
        self.node_id = node_id
        self.queues = {}
        self.locks = {}
        self.replication_lock = threading.Lock()
        
        os.makedirs(STORAGE_PATH, exist_ok=True)

    def get_queue(self, queue_name):
        if queue_name not in self.queues:
            queue_dir = os.path.join(STORAGE_PATH, queue_name)
            os.makedirs(queue_dir, exist_ok=True)
            
            self.queues[queue_name] = {
                'messages': [],
                'pending': set(),
                'acked': set(),
                'messages_file': os.path.join(queue_dir, "messages.log"),
                'acks_file': os.path.join(queue_dir, "acks.log")
            }
            self.locks[queue_name] = threading.Lock()
            self._load_queue_state(queue_name)
            
        return self.queues[queue_name]

    def _load_queue_state(self, queue_name):
        queue = self.queues[queue_name]
        # Load messages
        if os.path.exists(queue['messages_file']):
            with open(queue['messages_file'], 'r') as f:
                for line in f:
                    msg_id, timestamp, message = line.strip().split('|', 2)
                    queue['messages'].append((msg_id, message))
        
        # Load acknowledgments
        if os.path.exists(queue['acks_file']):
            with open(queue['acks_file'], 'r') as f:
                queue['acked'] = set(line.strip() for line in f)

    def enqueue(self, queue_name, message):
        queue = self.get_queue(queue_name)
        msg_id = f"{time.time_ns()}-{self.node_id}"
        
        with self.locks[queue_name]:
            # Write to local storage
            with open(queue['messages_file'], 'a') as f:
                f.write(f"{msg_id}|{time.time()}|{message}\n")
            queue['messages'].append((msg_id, message))
            
            # Replicate to other nodes
            self._replicate_message(queue_name, msg_id, message)
            
        return msg_id

    def _replicate_message(self, queue_name, msg_id, message):
        nodes = [n for n in NODES if n != f"http://localhost:{self.node_id}"]
        for node in nodes[:REPLICATION_FACTOR-1]:
            try:
                requests.post(
                    f"{node}/queue/{queue_name}",
                    data=json.dumps({'id': msg_id, 'message': message}),
                    headers={'Content-Type': 'application/json'}
                )
            except requests.exceptions.RequestException:
                pass

    def dequeue(self, queue_name):
        queue = self.get_queue(queue_name)
        with self.locks[queue_name]:
            for msg_id, message in queue['messages']:
                if msg_id not in queue['acked'] and msg_id not in queue['pending']:
                    queue['pending'].add(msg_id)
                    return {'id': msg_id, 'message': message}
            return None

    def ack(self, queue_name, msg_id):
        queue = self.get_queue(queue_name)
        with self.locks[queue_name]:
            if msg_id in queue['pending']:
                with open(queue['acks_file'], 'a') as f:
                    f.write(f"{msg_id}\n")
                queue['acked'].add(msg_id)
                queue['pending'].remove(msg_id)
                return True
            return False