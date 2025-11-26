#!/usr/bin/env python3
import requests
import json
import time
import uuid
import threading

class MesosScheduler:
    # Connecting to Mesos and setting up some basic DS to get my job done.
    def __init__(self):
        self.master_url = "http://localhost:5050"
        self.api_url = f"{self.master_url}/api/v1/scheduler"
        self.framework_id = None
        self.stream_id = None
        self.running = True
        self.tasks_launched = 0
        self.tasks_finished = 0
        self.task_info = {}
        
        # Just like K8's I am specifying each process (in this case two process one is basic shell scripting and another one is python file)
        self.processes = [
            {
                'name': 'hello-bash',
                'command': 'echo "Task 1 Starting" && for i in 1 2 3 4 5; do echo "Task 1: Step $i"; sleep 1; done && echo "Task 1 Complete"',
                'cpus': 0.1,
                'mem': 128
            },
            {
                'name': 'python-counter', 
                'command': 'python3 -c "import time; print(\\\"Task 2 Starting\\\"); time.sleep(2); print(\\\"Task 2: Count 1\\\"); time.sleep(1); print(\\\"Task 2: Count 2\\\"); time.sleep(1); print(\\\"Task 2: Count 3\\\"); time.sleep(1); print(\\\"Task 2 Complete\\\")"',
                'cpus': 0.1,
                'mem': 128
            }
        ]
    
    # Connecting to te link
    def subscribe(self):
        print("="*70)
        print("Connecting to Mesos...")
        print("="*70)
        
        subscribe_call = {
            "type": "SUBSCRIBE",
            "subscribe": {
                "framework_info": {
                    "user": "root",
                    "name": "ProcessControlFramework",
                    "capabilities": [{"type": "MULTI_ROLE"}],
                    "roles": ["*"]
                }
            }
        }
        
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Connection": "keep-alive"
        }
        
        response = requests.post(
            self.api_url,
            json=subscribe_call,
            headers=headers,
            stream=True
        )
        
        if response.status_code != 200:
            print(f"Failed: {response.status_code}")
            return False
        
        self.stream_id = response.headers.get('Mesos-Stream-Id')
        
        # Parse recordio stream
        buffer = b""
        subscribed = False
        
        for chunk in response.iter_content(chunk_size=4096):
            if not chunk:
                continue
                
            buffer += chunk
            
            while b'\n' in buffer:
                newline_idx = buffer.find(b'\n')
                try:
                    length = int(buffer[:newline_idx].decode())
                    start = newline_idx + 1
                    end = start + length
                    
                    if len(buffer) < end:
                        break
                    
                    data = buffer[start:end]
                    buffer = buffer[end:]
                    
                    event = json.loads(data.decode())
                    
                    if not subscribed and event.get('type') == 'SUBSCRIBED':
                        self.framework_id = event['subscribed']['framework_id']['value']
                        print("Framework Registered!")
                        print(f"   Framework ID: {self.framework_id}")
                        print(f"   Stream ID: {self.stream_id}")
                        print("="*70)
                        subscribed = True
                        continue
                    
                    if subscribed:
                        self._handle_event(event)
                        
                except:
                    buffer = buffer[newline_idx+1:]
                    break
                    
            if not self.running:
                break
        
        return True
    
    def _handle_event(self, event):
        etype = event.get('type')
        
        if etype == 'OFFERS':
            self._handle_offers(event['offers']['offers'])
        elif etype == 'UPDATE':
            self._handle_update(event['update']['status'])
        elif etype == 'HEARTBEAT':
            pass
    
    def _handle_offers(self, offers):
        print(f"\n Received {len(offers)} offer(s)")
        
        for offer in offers:
            cpus = mem = 0
            for r in offer.get('resources', []):
                if r['name'] == 'cpus':
                    cpus = r['scalar']['value']
                elif r['name'] == 'mem':
                    mem = r['scalar']['value']
            
            print(f"   CPUs: {cpus}, Memory: {mem} MB")
            
            if self.tasks_launched >= len(self.processes):
                self._decline_offer(offer['id']['value'])
                continue
            
            tasks = []
            for i in range(self.tasks_launched, len(self.processes)):
                proc = self.processes[i]
                if cpus >= proc['cpus'] and mem >= proc['mem']:
                    task = self._create_task(offer, proc)
                    tasks.append(task)
                    cpus -= proc['cpus']
                    mem -= proc['mem']
                    self.tasks_launched += 1
                    print(f"   Launching: {proc['name']}")
            
            if tasks:
                self._launch_tasks(offer['id']['value'], tasks)
            else:
                self._decline_offer(offer['id']['value'])
    
    def _create_task(self, offer, proc):
        task_id = f"{proc['name']}-{uuid.uuid4().hex[:8]}"
        self.task_info[task_id] = {'name': proc['name'], 'start': time.time()}
        
        return {
            "task_id": {"value": task_id},
            "agent_id": offer['agent_id'],
            "name": proc['name'],
            "command": {"shell": True, "value": proc['command']},
            "resources": [
                {"name": "cpus", "type": "SCALAR", "scalar": {"value": proc['cpus']}, "role": "*"},
                {"name": "mem", "type": "SCALAR", "scalar": {"value": proc['mem']}, "role": "*"}
            ]
        }
    
    def _launch_tasks(self, offer_id, tasks):
        self._send_call({
            "type": "ACCEPT",
            "framework_id": {"value": self.framework_id},
            "accept": {
                "offer_ids": [{"value": offer_id}],
                "operations": [{"type": "LAUNCH", "launch": {"task_infos": tasks}}]
            }
        })
    
    def _decline_offer(self, offer_id):
        self._send_call({
            "type": "DECLINE",
            "framework_id": {"value": self.framework_id},
            "decline": {"offer_ids": [{"value": offer_id}]}
        })
    
    def _handle_update(self, status):
        task_id = status['task_id']['value']
        state = status['state']
        
        print(f"\n{task_id}: {state}")
        
        if task_id in self.task_info:
            info = self.task_info[task_id]
            if state == 'TASK_RUNNING':
                print(f"   {info['name']} is running")
            elif state == 'TASK_FINISHED':
                elapsed = time.time() - info['start']
                print(f"   {info['name']} completed in {elapsed:.1f}s")
                self.tasks_finished += 1
                
                if self.tasks_finished >= len(self.processes):
                    print("\n" + "="*70)
                    print("ALL TASKS COMPLETED!")
                    print("="*70)
                    self._teardown()
            elif state in ['TASK_FAILED', 'TASK_LOST', 'TASK_ERROR']:
                print(f"   {info['name']} failed")
                self.tasks_finished += 1
        
        self._acknowledge_update(status)
    
    def _acknowledge_update(self, status):
        self._send_call({
            "type": "ACKNOWLEDGE",
            "framework_id": {"value": self.framework_id},
            "acknowledge": {
                "agent_id": status['agent_id'],
                "task_id": status['task_id'],
                "uuid": status['uuid']
            }
        })
    
    def _teardown(self):
        self._send_call({
            "type": "TEARDOWN",
            "framework_id": {"value": self.framework_id}
        })
        self.running = False
    
    def _send_call(self, call):
        try:
            requests.post(
                self.api_url,
                json=call,
                headers={
                    "Content-Type": "application/json",
                    "Mesos-Stream-Id": self.stream_id
                },
                timeout=5
            )
        except:
            pass

def main():
    print("\n" + "="*70)
    print("MESOS FRAMEWORK - LAUNCHING 2 PROCESSES")
    print("="*70 + "\n")
    
    scheduler = MesosScheduler()
    
    try:
        scheduler.subscribe()
    except KeyboardInterrupt:
        print("\n\nStopped")
        if scheduler.framework_id:
            scheduler._teardown()

if __name__ == "__main__":
    main()