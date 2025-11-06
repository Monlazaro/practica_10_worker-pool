package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

func worker(id int, jobs <-chan int, results chan<- int, errCh chan<- error, ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case job, ok := <-jobs:
			if !ok {
				return
			}

			fmt.Printf("worker %d empezó la tarea %d\n", id, job)

			// simular un fallo si la tarea es múltiplo de 7
			if job%7 == 0 {
				errMsg := fmt.Errorf("worker %d: tarea %d falló (divisible por 7)", id, job)
				select {
				case errCh <- errMsg:
				case <-ctx.Done():
				}
				return // este worker termina tras el error
			}

			time.Sleep(time.Second)
			fmt.Printf("worker %d terminó la tarea %d\n", id, job)

			select {
			case results <- job * 2:
			case <-ctx.Done():
				fmt.Printf("worker %d detenido por cancelación.\n", id)
				return
			}

		case <-ctx.Done():
			fmt.Printf("worker %d detenido por cancelación del contexto.\n", id)
			return
		}
	}
}

func main() {
	const numJobs = 20
	const numWorkers = 4

	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		fmt.Printf("\ntiempo total de ejecución: %v\n", elapsed)
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	jobs := make(chan int, numJobs)
	results := make(chan int, numJobs)
	errCh := make(chan error, 1) // buffer de 1 para evitar bloqueos

	var wg sync.WaitGroup

	// lanzar workers
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, errCh, ctx, &wg)
	}

	// enviar tareas en una goroutine separada
	go func() {
		for j := 1; j <= numJobs; j++ {
			select {
			case jobs <- j:
			case <-ctx.Done():
				fmt.Println("envío de tareas detenido por cancelación.")
				return
			}
		}
		close(jobs)
	}()

	// recoger resultados y escuchar errores simultáneamente
	collected := 0
	done := make(chan struct{})

	go func() {
		defer close(done)
		for collected < numJobs {
			select {
			case res := <-results:
				fmt.Printf("resultado recibido: %d\n", res)
				collected++
			case err := <-errCh:
				fmt.Printf("error: %v\n", err)
				cancel() // activa la cancelación global
				return
			case <-ctx.Done():
				fmt.Println("procesamiento cancelado.")
				return
			}
		}
	}()

	// esperar a que termine la recolección (por resultados o por error)
	<-done

	// esperar a que todos los workers terminen
	wg.Wait()

	fmt.Println("todos los workers terminaron.")
}