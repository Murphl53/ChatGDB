#include <stdio.h>
#include <limits.h>

int main(void) {
    int a = INT_MAX;
    // BUG: adding 1 to INT_MAX overflows a signed integer — undefined behaviour
    int b = a + 1;

    printf("INT_MAX     = %d\n", a);
    printf("INT_MAX + 1 = %d\n", b);  // likely prints a large negative number

    return 0;
}
