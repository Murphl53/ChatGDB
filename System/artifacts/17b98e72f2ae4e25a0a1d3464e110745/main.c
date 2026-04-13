#include <stdio.h>

int main(void) {
    int *p = NULL;
    *p = 42; // BUG: writing through NULL
    printf("%d\n", *p);
    return 0;
}
