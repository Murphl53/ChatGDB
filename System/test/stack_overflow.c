#include <stdio.h>

// BUG: infinite recursion — no base case, causes stack overflow
int factorial(int n) {
    return n * factorial(n - 1);
}

int main(void) {
    int n = 5;
    printf("factorial(%d) = %d\n", n, factorial(n));
    return 0;
}
