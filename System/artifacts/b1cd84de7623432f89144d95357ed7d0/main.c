#include <stdio.h>
#include <stdlib.h>
int main() {
    int *p = malloc(sizeof(int));
    *p = 99;
    free(p);
    printf("%d\n", *p);
    return 0;
}
