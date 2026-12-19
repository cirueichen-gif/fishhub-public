import json, sqlite3
from types import SimpleNamespace
from queue import Queue,Empty
from threading import Thread,Event

def cli(provider):
    def reply(prompt,history):
        return provider.run(SimpleNamespace(model=provider.model,title=prompt,
            skill='chat',inputs=list(history)))
    return reply

def offline(prompt,history):
    return f'離線回聲（第 {len(history)+1} 輪） {prompt}'

