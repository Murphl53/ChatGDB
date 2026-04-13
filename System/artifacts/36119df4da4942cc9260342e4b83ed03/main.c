#include <stdio.h>
#include <stdlib.h>
typedef struct Node { int val; struct Node *next; } Node;
int main() {
    Node *head = malloc(sizeof(Node));
    head->val = 1;
    head->next = malloc(sizeof(Node));
    head->next->val = 2;
    head->next->next = head;
    Node *curr = head;
    while (curr != NULL) {
        printf("%d\n", curr->val);
        curr = curr->next;
    }
    return 0;
}
