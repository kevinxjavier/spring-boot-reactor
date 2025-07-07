package com.kevinpina;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import reactor.core.publisher.Flux;

public class Backpressure {

	public static void main(String[] args) {
		System.out.println("---------------------------------- ExecutingEverything");
		
		ExecutingEverything();
		
		System.out.println("---------------------------------- ExecutingWithLimit1");
		
		ExecutingWithLimit1();
		
		System.out.println("---------------------------------- ExecutingWithLimit2");
		
		ExecutingWithLimit2();
	}
	
	public static void ExecutingEverything() {
		Flux.range(0, 10)
		.log() // To see the complete trace
		.subscribe();

		/*
		 * Console output:
		 *
22:08:16.615 [main] INFO reactor.Flux.Range.1 -- | onSubscribe([Synchronous Fuseable] FluxRange.RangeSubscription)
22:08:16.620 [main] INFO reactor.Flux.Range.1 -- | request(unbounded)
22:08:16.620 [main] INFO reactor.Flux.Range.1 -- | onNext(0)
22:08:16.620 [main] INFO reactor.Flux.Range.1 -- | onNext(1)
22:08:16.620 [main] INFO reactor.Flux.Range.1 -- | onNext(2)
22:08:16.620 [main] INFO reactor.Flux.Range.1 -- | onNext(3)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(4)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(5)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(6)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(7)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(8)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onNext(9)
22:08:16.621 [main] INFO reactor.Flux.Range.1 -- | onComplete()
		*/
	}
	
	public static void ExecutingWithLimit1() {
		Flux.range(0, 10)
		.log()
		.subscribe(new Subscriber<Integer>() {
			
			private Subscription s;
			private Integer limit = 2;
			private Integer consumed = 0;

			@Override
			public void onSubscribe(Subscription s) {
				this.s = s;
				// s.request(Long.MAX_VALUE); // Sending the max possible elements
				s.request(limit); // Executing every 2 elements
			}

			@Override
			public void onNext(Integer t) {
				System.out.println(t);
				consumed++;
				if (consumed == limit) {
					consumed = 0;
					s.request(limit);
				}
			}

			@Override
			public void onError(Throwable t) {
				// TODO Auto-generated method stub
			}

			@Override
			public void onComplete() {
				// TODO Auto-generated method stub
			}
		
		});
		
		/*
		 * Console output:
		 *
 22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onSubscribe([Synchronous Fuseable] FluxRange.RangeSubscription)
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(0)
0
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(1)
1
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(2)
2
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(3)
3
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(4)
4
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(5)
5
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(6)
6
22:08:16.623 [main] INFO reactor.Flux.Range.2 -- | onNext(7)
7
22:08:16.624 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.624 [main] INFO reactor.Flux.Range.2 -- | onNext(8)
8
22:08:16.624 [main] INFO reactor.Flux.Range.2 -- | onNext(9)
9
22:08:16.624 [main] INFO reactor.Flux.Range.2 -- | request(2)
22:08:16.624 [main] INFO reactor.Flux.Range.2 -- | onComplete()
		 */
	}

	public static void ExecutingWithLimit2() {
		Flux.range(0, 10)
		.log() 
		.limitRate(2)
		.subscribe();
		
		/*
		 * Console output:
		 *
22:08:16.649 [main] INFO reactor.Flux.Range.3 -- | onSubscribe([Synchronous Fuseable] FluxRange.RangeSubscription)
22:08:16.654 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.654 [main] INFO reactor.Flux.Range.3 -- | onNext(0)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(1)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(2)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(3)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(4)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(5)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(6)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(7)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.655 [main] INFO reactor.Flux.Range.3 -- | onNext(8)
22:08:16.656 [main] INFO reactor.Flux.Range.3 -- | onNext(9)
22:08:16.656 [main] INFO reactor.Flux.Range.3 -- | request(2)
22:08:16.656 [main] INFO reactor.Flux.Range.3 -- | onComplete()
		 */
	}

}
