from flask import Flask, request, jsonify
from queue_manager import QueueManager
import threading
import argparse

app = Flask(__name__)
queue_manager = None

@app.route('/queue/<queue_name>', methods=['POST'])
def enqueue(queue_name):
    data = request.get_json()
    if data and 'message' in data:
        msg_id = queue_manager.enqueue(queue_name, data['message'])
        return jsonify({'id': msg_id}), 201
    return jsonify({'error': 'Invalid request'}), 400

@app.route('/queue/<queue_name>', methods=['GET'])
def dequeue(queue_name):
    message = queue_manager.dequeue(queue_name)
    return jsonify(message) if message else ('', 204)

@app.route('/queue/<queue_name>/ack', methods=['POST'])
def acknowledge(queue_name):
    data = request.get_json()
    if data and 'id' in data:
        success = queue_manager.ack(queue_name, data['id'])
        return jsonify({'status': 'ACKED' if success else 'FAILED'})
    return jsonify({'error': 'Missing message ID'}), 400

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=5000)
    args = parser.parse_args()
    
    queue_manager = QueueManager(args.port)
    app.run(host='0.0.0.0', port=args.port)