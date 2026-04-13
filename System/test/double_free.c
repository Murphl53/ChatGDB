#include <stdio.h>
#include <stdlib.h>

int main(void) {
    int *p = malloc(sizeof(int));
    if (!p) return 1;

    *p = 99;
    printf("Value: %d\n", *p);

    free(p);
    // BUG: freeing the same pointer a second time — undefined behaviour
    free(p);

    return 0;
}
