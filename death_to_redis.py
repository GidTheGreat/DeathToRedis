
"""Works for one symbol only"""
from datetime import datetime
from multiprocessing import Manager,Process
import random
import time
import sys
import math

class LiveData:
    def __init__(self):
        self.manager = Manager()
        self.m_channels = self.manager.list()
        
        self.ticks = self.manager.list()
        self.candles_1min = self.manager.list()
        self.candles_5min = self.manager.list()
        self.candles_15min = self.manager.list()
        self.candles_30min = self.manager.list()
        self.candles_1hr = self.manager.list()
        self.candles_4hr = self.manager.list()
        
        self.relevant_queues = self.manager.dict()
        self.relevant_pos = self.manager.dict()
        
        self.channel_events = self.manager.dict()
        
    def subscribe(self, channel_name):
        self.m_channels.append(channel_name)
        self.relevant_queues[channel_name] = self.manager.Queue()
        
        self.channel_events[channel_name] = self.manager.Event()
        return (self.relevant_queues[channel_name],
        self.channel_events[channel_name])
        
    def publish(self,channel_name):
        mo = getattr(self,channel_name)
        q = self.relevant_queues.get(channel_name)
        last_pos = self.relevant_pos.get(channel_name,0)
        if not q:
            return
        q.put(mo[last_pos:])
        self.relevant_pos[channel_name] = len(mo)
        


def A(d):
    print("nowA:",datetime.now())
    while True:
        d.ticks.append(math.floor(random.random()*100))
        d.publish("ticks")
        time.sleep(5)

def B(d):
    print("nowB:",datetime.now())
    queue,_ = d.subscribe("ticks")
    while True:
        m = queue.get()
        print("list:",m)
        print(d.ticks)
        
    
    
if __name__ == '__main__':
    ld = LiveData()
    p1 = Process(target=A,args=(ld,))
    p2 = Process(target=B,args=(ld,))
    
    p1.start()
    p2.start()
    p1.join()
    p2.join()