#include <stdio.h>

int main(void) {
    int sum;          // BUG: never initialised — contains garbage value
    int values[5] = {1, 2, 3, 4, 5};

    for (int i = 0; i < 5; i++) {
        sum += values[i];
    }

    printf("Sum = %d\n", sum);
    return 0;
}
