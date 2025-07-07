package com.kevinpina;

import reactor.core.publisher.Flux;

public class Range {

	public static void main(String[] args) {
		Range1();
	}
	
	public static void Range1() {
		Flux<Integer> ranges = Flux.range(0, 4);
		
		Flux<String> stringRanges = Flux.just(1, 2, 3, 4)
			.map(i -> i * 2)
			.zipWith(ranges, (one, two) -> String.format("First flux: %d, Second Flux %d", one, two));
		
		stringRanges.subscribe(System.out::println);

		/*
		 * Console output:
		 * 
			First flux: 2, Second Flux 0
			First flux: 4, Second Flux 1
			First flux: 6, Second Flux 2
			First flux: 8, Second Flux 3
		 */
	}

}
