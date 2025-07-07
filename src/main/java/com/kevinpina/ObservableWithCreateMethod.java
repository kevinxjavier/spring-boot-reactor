package com.kevinpina;

import java.util.Timer;
import java.util.TimerTask;

import reactor.core.publisher.Flux;

public class ObservableWithCreateMethod {

	public static void main(String[] args) {
		FromCreate();
	}
	
	public static void FromCreate() {
		// Both Fluxes will execute in parallel "like they were Threads"
		
		Flux.create(emitter -> {
			Timer timer = new Timer();
			timer.schedule(new TimerTask() {
				
				private Integer counter = 0;
				
				@Override
				public void run() {
					emitter.next(++counter);
					
					// Finish with Success
					if (counter == 4) {
						emitter.complete();
					}
				}
			}, 1000, 1000); //task, delay, period
		})
		
		.doOnNext(System.out::println)
		.doOnComplete(() -> System.out.println("We have finished"))
		.subscribe();
		
		// Same as
		Flux.create(emitter -> {
			Timer timer = new Timer();
			timer.schedule(new TimerTask() {
				
				private Integer counter = 0;
				
				@Override
				public void run() {
					emitter.next(++counter);
					
					// Finish with Success
					if (counter == 4) {
						emitter.complete();
					}
					
					// Finish with Error
					if (counter == 3) {
						timer.cancel();
						emitter.error(new InterruptedException("Flux have been stop in 3"));
					}
				}
			}, 1000, 1000); //task, delay, period
		})
		
		.subscribe(next -> System.err.println(next), 
				error -> System.err.println(error.getMessage()),
				() -> System.out.println("We have finished"));
		
		
		/*
		 * Console output:
		 * 
		 	1
			1
			2
			2
			3
			3
			Flux have been stop in 3
			4
			We have finished
		 */
	}

}
