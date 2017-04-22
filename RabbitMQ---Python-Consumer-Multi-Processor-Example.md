# RabbitMQ - Python Consumer Multi Processor Example

## 1 Pub , 2 MQ, 2 C model
P ------MQ1(hello) ------ C1
       ┗MQ2(world) ------ C2

MultiProcess use multiprocess.Lock 
### thread 와 다르게 multiprocess 를 사용할 경우, multiprocessing.Lock() 을 사용하여 동기화 한다.


> from multiprocessing import Process
> import time
> import multiprocessing
> import threading
> import os
> import pika

> def processHello(lock):
> 	connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
> 	channelHello = connection.channel()
> 	

> 	try:
> 		channelHello.queue_declare(queue='hello')
> 		channelHello.basic_consume(callbackHello, queue='hello', no_ack=True)
> 	except Exception as e:
> 		print("queue exception %s" % e)

> 	print("Start processHello")
> 	try:
> 		channelHello.start_consuming()
> 	except Exception as e:
> 		print("processHello exception : %s" % e)


> def callbackHello(ch, method, properties, body):
> 	lock.acquire()
> 	print(" [1] Received %r" % body)
> 	time.sleep(5)
> 	lock.release()


> def processWorld(lock):
> 	connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
> 	channelWorld = connection.channel()

> 	try :	
> 		channelWorld.queue_declare(queue='world')
> 		channelWorld.basic_consume(callbackWorld, queue='world', no_ack=True)
> 	except Exception as e:
> 		print("queue exception %s" % e)

> 	print("Start processWorld")
> 	try:
> 		channelWorld.start_consuming()
> 	except Exception as e:
> 		print("processWorld exception : %s" % e)



> def callbackWorld(ch, method, properties, body):
> 	lock.acquire()
> 	print(" [2] Received %r" % body)
> 	lock.release()


> if __name__ == '__main__':
> 	lock = multiprocessing.Lock()
> 	
> 	pHello = Process(target=processHello, args=(lock,))
> 	pHello.start()

> 	pWorld = Process(target=processWorld, args=(lock,))
> 	pWorld.start()

> 	try:
> 		while True:
> 			continue
> 	except KeyboardInterrupt:
> 		print(" [*] Exiting...")
> 		pHello.join()
> 		pWorld.join()

