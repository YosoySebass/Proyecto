#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>
#include <math.h>

// --- CONSTANTES 
// Número de hilos de procesamiento
#define NUM_HILOS 4          

// Número total de transacciones a simular
#define NUM_TRANSACCIONES 20   

// Límite para la simulación de cálculo pesado
#define LIMITE_DE_CALCULO 50000000 

// --- VARIABLES GLOBALES Y SINCRONIZACIÓN 
// Mutex para proteger recursos compartidos 
pthread_mutex_t mut_recurso_compartido; 

// Recurso compartido: suma total de resultados 
// long long para evitar desbordamientos
long long resultado_global_agregado = 0; 

/*
    Estructura para almacenar los datos de cada transacción
    Se utiliza estructuras dado que pthread_create() solo acepta un puntero void*
    Se hace un "empaquetado" de los datos necesarios para cada hilo en la estrucutura
    y le pasamos un puntero a esa estructura.
*/ 

// Estructura para almacenar los datos de cada transacción
typedef struct { 
    int id_tarea;               // ID de la transacción (1 a NUM_TRANSACCIONES)
    long long valor_calculado;  // Resultado del cálculo
    double tiempo_ms;           // Tiempo de ejecución en milisegundos
} Tarea;

// Array que contendrá todas las transacciones
// Registra de forma individual los resultados de las 20 tareas
Tarea listado_tareas[NUM_TRANSACCIONES]; 

// Estructura para pasar argumentos a cada hilo
typedef struct { 
    int id_hilo;        // ID del hilo (1 a NUM_HILOS)
    int indice_inicio;  //donde empieza
    int indice_fin;     //donde termina
} ArgumentosHilo; 

/*
  time_diff_ms      ->Calcula la diferencia de tiempo entre dos estructuras timespec en milisegundos.
  start             ->Tiempo de inicio.
  end               ->Tiempo de fin.
  struct timespec   -> para mayor precisión en la medición del tiempo.
*/
double time_diff_ms(struct timespec *start, struct timespec *end) {
    return (end->tv_sec - start->tv_sec) * 1000.0 + 
           (end->tv_nsec - start->tv_nsec) / 1000000.0;
}

/*
    Función que cada hilo ejecutará para procesar su conjunto de transacciones.
*/
void *procesar_tareas_paralelo(void *arg) { 
    // Convertir el puntero void* de vuelta a la estructura ArgumentosHilo
    ArgumentosHilo *args = (ArgumentosHilo *)arg;
    int i;
    
    // Mostrar información del hilo y su rango de transacciones
    printf(" Hilo %d iniciado, procesando transacciones desde el ID: %d hasta el ID:  %d \n", 
        args->id_hilo, args->indice_inicio + 1, args->indice_fin + 1);


    for (i = args->indice_inicio; i <= args->indice_fin; i++) {
        // De la librería time.h para almacenar tiempos con mejor precisión
        struct timespec start_time, end_time;
        long long resultado = 0;
        
        // Inicio de la transacción
        clock_gettime(CLOCK_MONOTONIC, &start_time);
        
        // Simula un cálculo matemático intensivo en un bucle grande  (Cálculo Pesado - Senos y Cosenos)
        double valor = 0.0;
        for (long long j = 1; j <= LIMITE_DE_CALCULO; j++) {
            // Se utiliza el seno, coseno y logaritmo.
            valor += sin((double)j) * cos((double)j) + log((double)j); 
        }
        // Asignar una parte del resultado al resultado para sumarlo.
        resultado = (long long)valor;

        // Fin de la transacción
        clock_gettime(CLOCK_MONOTONIC, &end_time);

        // Almacenar el resultado y el tiempo
        listado_tareas[i].valor_calculado = resultado;
        listado_tareas[i].tiempo_ms = time_diff_ms(&start_time, &end_time);

        // --- SINCRONIZACIÓN 
        // mutex para proteger el acceso a 'resultado_global_agregado'
        pthread_mutex_lock(&mut_recurso_compartido);
        
        // Actualizar el recurso compartido
        resultado_global_agregado += resultado;

        // Mostrar el resultado de la transacción individual 
        printf(" Hilo %d ->  Transacción ID %d completada. Tiempo: %.3f ms\n", 
            args->id_hilo, listado_tareas[i].id_tarea, listado_tareas[i].tiempo_ms);
        
        // Liberar el mutex
        pthread_mutex_unlock(&mut_recurso_compartido);
    }
    
    printf("Hilo %d finalizado.\n", args->id_hilo);
    pthread_exit(NULL);
}


// --- FUNCIÓN PRINCIPAL
int main() {
    
    pthread_t hilos_trabajo[NUM_HILOS];
    ArgumentosHilo args_trabajo[NUM_HILOS]; 
    struct timespec tiempo_inicio_total, tiempo_fin_total;
    double total_tiempo_paralelo;
    int i;

    printf("--- Simulador de Procesamiento Paralelo de Transacciones ---\n");
    printf(" Transacciones Totales: %d | Hilos de Procesamiento: %d\n", NUM_TRANSACCIONES, NUM_HILOS);
    
    // Inicializar transacciones
    for (i = 0; i < NUM_TRANSACCIONES; i++) {
        listado_tareas[i].id_tarea = i + 1;
        listado_tareas[i].valor_calculado = 0;
        listado_tareas[i].tiempo_ms = 0.0;
    }

    // Inicializar Mutex
    if (pthread_mutex_init(&mut_recurso_compartido, NULL) != 0) {
        perror(" ---> Error al inicializar mutex");
        return 1;
    }

    // Inicio del procesamiento paralelo total
    clock_gettime(CLOCK_MONOTONIC, &tiempo_inicio_total);

    // Creación de hilos
    int tareas_por_hilo = NUM_TRANSACCIONES / NUM_HILOS;
    int trareas_sobrantes = NUM_TRANSACCIONES % NUM_HILOS;
    int valor_de_tarea = 0;

    for (i = 0; i < NUM_HILOS; i++) {
        // Calcular la carga de trabajo para este hilo
        // ? operador ternario para distribuir tareas sobrantes
        int carga_de_trabajo = tareas_por_hilo + (i < trareas_sobrantes ? 1 : 0);
        
        args_trabajo[i].id_hilo = i + 1; // ID del hilo
        
        // Indica donde empieza a trabajar dentro del array
        args_trabajo[i].indice_inicio = valor_de_tarea; 

        // Indica donde termina de trabajar dentro del array
        args_trabajo[i].indice_fin = valor_de_tarea + carga_de_trabajo - 1; 

        // Para que los hilos inicien su trabajo de manera paralela de forma separada
        /*
            hilos_trabajo[i]            -> dirección de memoria donde se almacenará el ID del hilo creado
            NULL                        -> atributos por defecto
            procesar_tareas_paralelo    -> función que ejecutará el hilo
            &args_trabajo[i]            -> argumentos para la función del hilo que contiene el inicio y fin 
                                            para que el hilo sepa que debe hacer
        */
        if (pthread_create(&hilos_trabajo[i], NULL, procesar_tareas_paralelo, &args_trabajo[i]) != 0) {
            perror(" ---> Error al crear hilo");
            return 1;
        }

        // Actualizar el índice de la siguiente tarea
        valor_de_tarea += carga_de_trabajo;
    }

    
    for (i = 0; i < NUM_HILOS; i++) {
        // Esperar a que cada hilo termine
        if (pthread_join(hilos_trabajo[i], NULL) != 0) {
            perror(" ---> Error al esperar hilo");
            return 1;
        }
    }
    
    // Fin del procesamiento paralelo total
    clock_gettime(CLOCK_MONOTONIC, &tiempo_fin_total);

    // Calcula y muestra el tiempo total de ejecución total paralelo
    total_tiempo_paralelo = time_diff_ms(&tiempo_inicio_total, &tiempo_fin_total);

    printf("\n--- RESULTADOS FINALES ---\n");
    printf("Tiempo total de procesamiento paralelo: %.3f ms\n", total_tiempo_paralelo);
    printf("Valor total agregado (recurso compartido): %lld\n", resultado_global_agregado);

    // Análisis de Tiempos por Transacción
    printf("\n ------------------------------------------------------");
    printf("\n|    Análisis de Tiempos de Ejecución Individuales     |\n");
    printf(" ------------------------------------------------------ \n ");
    
    // Suma de tiempos individuales y tiempo máximo
    double tiempo_total_individual = 0.0;
    // Control de tiempo máximo para encontrar la tarea lenta (cuello de botella)
    double tiempo_maximo_individual = 0.0;
    
    for (i = 0; i < NUM_TRANSACCIONES; i++) {
        /*
        Recorre el array listado_tareas para sumar los tiempos individuales
        para obtener el tiempo secuencal teórico, para comparar con el paralelo
        */ 
       
       tiempo_total_individual += listado_tareas[i].tiempo_ms;
        if (listado_tareas[i].tiempo_ms > tiempo_maximo_individual) {
            tiempo_maximo_individual = listado_tareas[i].tiempo_ms;
        }
    }
    
    printf("\n ------------------------------------------------------ \n");
    printf("| Suma de tiempos individuales (secuencial teórico): %.3f ms\n", tiempo_total_individual);
    printf("| Tiempo promedio por transacción: %.3f ms\n", tiempo_total_individual / NUM_TRANSACCIONES);
    printf("| Tiempo máximo de una transacción: %.3f ms\n", tiempo_maximo_individual);
    printf(" ------------------------------------------------------\n ");

    // libera recursos del mutex
    pthread_mutex_destroy(&mut_recurso_compartido);

    return 0;
}