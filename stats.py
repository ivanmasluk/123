#!/usr/bin/env python3
from store import OrderStore

if __name__ == "__main__":
    s = OrderStore()
    print(s.stats())
