
"""NB:One writer per procees"""
from datetime import datetime
from multiprocessing import Manager,Process
from multiprocessing.managers import DictProxy, ListProxy
from collections import defaultdict
import random
import time
import sys
import math
import string

class LiveData:
    def __init__(self):
        self.manager = Manager()
        self.m_channels = self.manager.dict()
        self.market_data = self.manager.dict()
     
        self.relevant_pos = self.manager.dict()
        
    def subscribe(self, channel_name, subscriber):
        if not self.m_channels.get(channel_name):
            self.m_channels[channel_name] = self.manager.list()
        sub_queue = self.manager.Queue()
        self.m_channels[channel_name].append(
        {subscriber:sub_queue})
        return sub_queue
        
    def publish(self, channel_name, key):
        subscriber_list = self.m_channels[channel_name]
        val = self._latest_val(channel_name, key)
        for subscriber_deets in subscriber_list:
            sub_queue = list(subscriber_deets.values())[0]
            
            if not sub_queue:
                return
            sub_queue.put((channel_name, key, val))
            
    def _latest_val(self, channel_name, key):
        data_present = self.market_data[channel_name][key]
        last_pos = self.relevant_pos.get(channel_name,{}).get(key,0)
        relevant_slice = data_present[last_pos:]
        self._pos_util(channel_name, key, len(data_present))
        return relevant_slice[0]
        
    def _pos_util(self, channel_name, key, pos):
        if not self.relevant_pos.get(channel_name):
            self.relevant_pos[channel_name] = self.manager.dict()
        self.relevant_pos[channel_name][key] = pos
                  
    def market_data_update(self, data_type, key, value):
        if not self.market_data.get(data_type):
            self.market_data[data_type] = self.manager.dict()
        if not self.market_data[data_type].get(key):
            self.market_data[data_type][key] = self.manager.list()
            
        self.market_data[data_type][key].append(value)
        
    def reset(self):
         self.market_data.clear()
         self.relevant_pos.clear()
        


def unwrap(obj):
    if isinstance(obj, DictProxy):
        return {k: unwrap(v) for k, v in obj.items()}
    elif isinstance(obj, ListProxy):
        return [unwrap(v) for v in obj]
    elif isinstance(obj, defaultdict):
        return {k: unwrap(v) for k, v in obj.items()}
    elif isinstance(obj, dict):
        return {k: unwrap(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [unwrap(v) for v in obj]
    else:
        return obj


    
        
    
def A(d):
    while True:
        key = random.choice(["btcusdt","piusdt"])
        value = (math.floor(random.random()*100))
        d.market_data_update("ticks",key,value)
        d.publish("ticks", key)
        time.sleep(5)

def B(d):
    queue = d.subscribe("ticks","candle maker")
    
    while True:
        c,k,m = queue.get()
        print("list:",unwrap(d.market_data))
        print("channel:",c,",key:",k,",latest val:",m)
        
        
        
    
    
if __name__ == '__main__':
    ld = LiveData()
    
    p1 = Process(target=A,args=(ld,))
    p2 = Process(target=B,args=(ld,))
    
    #p1.start()
    #p2.start()
    p1.join()
    p2.join()