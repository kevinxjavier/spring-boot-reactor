# Getting Started

### Reference Documentation
For further reference, please consider the following sections:

* [ReactiveX](https://reactivex.io)
* [Project Reactor](https://projectreactor.io)

### Create Maven SpringBoot Reactor Project
```
	$ curl https://start.spring.io/starter.zip?name=spring-boot-reactor1&groupId=com.kevinpina&artifactId=spring-boot-reactor1&version=0.0.1-SNAPSHOT&description=Reactor+demo+project+for+Spring+Boot&packageName=com.kevinpina&type=maven-project&packaging=jar&javaVersion=17&language=java&bootVersion=3.5.3
```

### Documentation
* Mono.just() is an Observable, 0 to 1 
* Flux.just() is an Observable, 0 to many.
* .subscribe() is an Observer.

### Examples Classes
* [01] SpringBootApplication.java "Init Example"
* [02] Map.java
* [03] Filter.java
* [04] ObserverAreInmutable.java
* [05] FluxFromList.java
* [06] FlatMap.java							Fusion 2 Fluxes
* [07] ZipWith.java							Fusion 2 Fluxes
* [08] Range.java
* [09] Interval.java
* [10] ObservableWithCreateMethod.java 		Creating an Observable with a create method
* [11] Backpressure.java