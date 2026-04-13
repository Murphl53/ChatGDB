#include <stdio.h>
#include <stdlib.h>

int divide(int a, int b) {
    int result = a / b;   // <- crash when b == 0
    return result;
}

void process(int x) {
    int y = x - 3;
    int z = divide(10, y);
    printf("Result: %d\n", z);
}

int main(int argc, char **argv) {
    int input = 3;

    if (argc > 1) {
        input = atoi(argv[1]);
    }

    printf("Input = %d\n", input);
    process(input);

    printf("Done\n");
    return 0;
}
