#include <iostream>
#include <vector>
#include <random>
#include <chrono>
#include <algorithm>
#include <cmath>
#include <limits>
#include <iomanip>

using namespace std;
using namespace std::chrono;

const int N = 100;

void printArray(const int arr[], int size) {
    for (int i = 0; i < size; i++) {
        cout << arr[i];
        if (i < size - 1) cout << " ";
    }
    cout << "\n";
}

void fillRandom(int arr[], int size) {
    mt19937 gen(random_device{}());
    uniform_int_distribution<> d(-99, 99);
    for (int i = 0; i < size; i++) {
        arr[i] = d(gen);
    }
}

void fillManual(int arr[], int size) {
    cout << "Vvedite " << size << " celih chisel:\n";
    for (int i = 0; i < size; i++) {
        cin >> arr[i];
    }
}

void copyArray(const int src[], int dst[], int size) {
    for (int i = 0; i < size; i++) {
        dst[i] = src[i];
    }
}

void bubbleSort(int arr[], int size) {
    for (int i = 0; i < size - 1; i++) {
        for (int j = 0; j < size - i - 1; j++) {
            if (arr[j] > arr[j + 1]) {
                swap(arr[j], arr[j + 1]);
            }
        }
    }
}

void insertionSort(int arr[], int size) {
    for (int i = 1; i < size; i++) {
        int key = arr[i];
        int j = i - 1;
        while (j >= 0 && arr[j] > key) {
            arr[j + 1] = arr[j];
            j--;
        }
        arr[j + 1] = key;
    }
}

void selectionSort(int arr[], int size) {
    for (int i = 0; i < size - 1; i++) {
        int minIdx = i;
        for (int j = i + 1; j < size; j++) {
            if (arr[j] < arr[minIdx]) {
                minIdx = j;
            }
        }
        swap(arr[i], arr[minIdx]);
    }
}

void cocktailSort(int arr[], int size) {
    bool swapped = true;
    int start = 0;
    int end = size - 1;
    while (swapped) {
        swapped = false;
        for (int i = start; i < end; i++) {
            if (arr[i] > arr[i + 1]) {
                swap(arr[i], arr[i + 1]);
                swapped = true;
            }
        }
        if (!swapped) break;
        end--;
        swapped = false;
        for (int i = end - 1; i >= start; i--) {
            if (arr[i] > arr[i + 1]) {
                swap(arr[i], arr[i + 1]);
                swapped = true;
            }
        }
        start++;
    }
}

int partition(int arr[], int low, int high) {
    int pivot = arr[high];
    int i = low - 1;
    for (int j = low; j < high; j++) {
        if (arr[j] <= pivot) {
            i++;
            swap(arr[i], arr[j]);
        }
    }
    swap(arr[i + 1], arr[high]);
    return i + 1;
}

void quickSort(int arr[], int low, int high) {
    if (low < high) {
        int pi = partition(arr, low, high);
        quickSort(arr, low, pi - 1);
        quickSort(arr, pi + 1, high);
    }
}

void quickSortWrapper(int arr[], int size) {
    quickSort(arr, 0, size - 1);
}

long long measureSort(void (*sortFunc)(int[], int), int arr[], int size) {
    int temp[N];
    copyArray(arr, temp, size);
    auto t1 = steady_clock::now();
    sortFunc(temp, size);
    auto t2 = steady_clock::now();
    return duration_cast<microseconds>(t2 - t1).count();
}

pair<int, int> findMinMax(const int arr[], int size) {
    int mn = arr[0], mx = arr[0];
    for (int i = 1; i < size; i++) {
        if (arr[i] < mn) mn = arr[i];
        if (arr[i] > mx) mx = arr[i];
    }
    return {mn, mx};
}

int linearSearch(const int arr[], int size, int value) {
    for (int i = 0; i < size; i++) {
        if (arr[i] == value) return i;
    }
    return -1;
}

int binarySearch(const int arr[], int size, int value) {
    int left = 0, right = size - 1;
    while (left <= right) {
        int mid = left + (right - left) / 2;
        if (arr[mid] == value) return mid;
        if (arr[mid] < value) left = mid + 1;
        else right = mid - 1;
    }
    return -1;
}

int countLessThan(const int arr[], int size, int a) {
    int cnt = 0;
    for (int i = 0; i < size; i++) {
        if (arr[i] < a) cnt++;
        else break;
    }
    return cnt;
}

int countGreaterThan(const int arr[], int size, int b) {
    int cnt = 0;
    for (int i = size - 1; i >= 0; i--) {
        if (arr[i] > b) cnt++;
        else break;
    }
    return cnt;
}

void individualTask(int arr[], int size) {
    cout << "\n=== Individualnoe zadanie ===\n";
    cout << "Uvelichit kazhdyy chetnyy element na vvedyonnoe znachenie.\n";
    cout << "Kazhdyy nechetnyy element razdelit na 2 (tselochislennoe delenie).\n";
    cout << "Vyvesti kolichestvo elementov, kotorye ne delyatsya na 3, 5, 7, 9.\n\n";

    int temp[N];
    copyArray(arr, temp, size);

    int delta;
    cout << "Vvedite znachenie dlya uvelicheniya chetnyh elementov: ";
    cin >> delta;

    for (int i = 0; i < size; i++) {
        if (temp[i] % 2 == 0) {
            temp[i] += delta;
        } else {
            temp[i] /= 2;
        }
    }

    cout << "Massiv posle preobrazovaniya:\n";
    printArray(temp, size);

    int count = 0;
    for (int i = 0; i < size; i++) {
        int x = temp[i];
        if (x % 3 != 0 && x % 5 != 0 && x % 7 != 0 && x % 9 != 0) {
            count++;
        }
    }
    cout << "Kolichestvo elementov, ne delyashchihsya na 3, 5, 7, 9: " << count << "\n";
}

void showMenu() {
    cout << "\n========== MENU ==========\n";
    cout << "1. Sozdat massiv (sluchaynyy)\n";
    cout << "2. Sozdat massiv (vruchnuyu)\n";
    cout << "3. Pokazat massiv\n";
    cout << "4. Sortirovki + zamery vremeni\n";
    cout << "5. Min/Max + srednee + indeksy\n";
    cout << "6. Kolichestvo elementov < a (v otsortirovannom)\n";
    cout << "7. Kolichestvo elementov > b (v otsortirovannom)\n";
    cout << "8. Poisk chisla (lineynyy vs binarnyy)\n";
    cout << "9. Obmen elementov po indeksam\n";
    cout << "10. Individualnoe zadanie\n";
    cout << "0. Vyhod\n";
    cout << "Vyberite punkt: ";
}

int main() {
    int arr[N];
    int sorted[N];
    bool hasArray = false;
    bool isSorted = false;

    ios::sync_with_stdio(false);
    cin.tie(nullptr);

    cout << "Laboratornaya rabota: Odnomernye staticheskie massivy\n";
    cout << "N = " << N << ", diapazon [-99, 99]\n";

    while (true) {
        showMenu();
        int choice;
        if (!(cin >> choice)) break;

        switch (choice) {
            case 0:
                cout << "Vyhoda.\n";
                return 0;

            case 1: {
                fillRandom(arr, N);
                hasArray = true;
                isSorted = false;
                cout << "Massiv zapolnen sluchaynymi znacheniyami.\n";
                printArray(arr, N);
                break;
            }

            case 2: {
                fillManual(arr, N);
                hasArray = true;
                isSorted = false;
                cout << "Massiv sozdan vruchnuyu.\n";
                break;
            }

            case 3: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                cout << "Tekushchiy massiv:\n";
                printArray(arr, N);
                if (isSorted) {
                    cout << "(massiv otsortirovan)\n";
                }
                break;
            }

            case 4: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                cout << "\n--- Sortirovki (vremya v mikrosekundah) ---\n";

                long long tBubble = measureSort(bubbleSort, arr, N);
                cout << "Bubble sort:     " << tBubble << " us\n";

                long long tInsert = measureSort(insertionSort, arr, N);
                cout << "Insertion sort:  " << tInsert << " us\n";

                long long tSelect = measureSort(selectionSort, arr, N);
                cout << "Selection sort:  " << tSelect << " us\n";

                long long tCocktail = measureSort(cocktailSort, arr, N);
                cout << "Cocktail sort:   " << tCocktail << " us\n";

                long long tQuick = measureSort(quickSortWrapper, arr, N);
                cout << "Quick sort:      " << tQuick << " us\n";

                cout << "\nSravnenie: Quick sort dolzhen byt znachitelno bystree O(n^2) sortirovok.\n";

                copyArray(arr, sorted, N);
                quickSortWrapper(sorted, N);
                isSorted = true;
                cout << "Massiv otsortirovan (Quick sort) dlya dalneyshih operatsiy.\n";
                cout << "Otsortirovannyy massiv:\n";
                printArray(sorted, N);
                break;
            }

            case 5: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }

                auto t1 = steady_clock::now();
                auto [mnU, mxU] = findMinMax(arr, N);
                auto t2 = steady_clock::now();
                long long usUnsorted = duration_cast<microseconds>(t2 - t1).count();

                cout << "\nNeotsortirovannyy massiv:\n";
                cout << "Min = " << mnU << ", Max = " << mxU << "\n";
                cout << "Vremya poiska min/max: " << usUnsorted << " us\n";

                if (!isSorted) {
                    copyArray(arr, sorted, N);
                    quickSortWrapper(sorted, N);
                    isSorted = true;
                }

                t1 = steady_clock::now();
                auto [mnS, mxS] = findMinMax(sorted, N);
                t2 = steady_clock::now();
                long long usSorted = duration_cast<microseconds>(t2 - t1).count();

                cout << "\nOtsortirovannyy massiv:\n";
                cout << "Min = " << mnS << ", Max = " << mxS << "\n";
                cout << "Vremya poiska min/max: " << usSorted << " us\n";
                cout << "(v otsortirovannom min = arr[0], max = arr[N-1] — O(1))\n";

                double avg = (static_cast<double>(mnS) + mxS) / 2.0;
                int avgRound = static_cast<int>(round(avg));
                cout << "\nSrednee min i max: " << fixed << setprecision(2) << avg
                     << " (okruglyonno: " << avgRound << ")\n";

                vector<int> indices;
                t1 = steady_clock::now();
                for (int i = 0; i < N; i++) {
                    if (sorted[i] == avgRound) {
                        indices.push_back(i);
                    }
                }
                t2 = steady_clock::now();
                long long usSearch = duration_cast<microseconds>(t2 - t1).count();

                cout << "Indeksy elementov, ravnyh " << avgRound << ": ";
                if (indices.empty()) {
                    cout << "net\n";
                } else {
                    for (size_t i = 0; i < indices.size(); i++) {
                        cout << indices[i];
                        if (i + 1 < indices.size()) cout << " ";
                    }
                    cout << "\nKolichestvo: " << indices.size() << "\n";
                }
                cout << "Vremya poiska: " << usSearch << " us\n";
                break;
            }

            case 6: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                if (!isSorted) {
                    copyArray(arr, sorted, N);
                    quickSortWrapper(sorted, N);
                    isSorted = true;
                    cout << "Massiv otsortirovan.\n";
                }
                int a;
                cout << "Vvedite chislo a: ";
                cin >> a;
                int cnt = countLessThan(sorted, N, a);
                cout << "Kolichestvo elementov < " << a << ": " << cnt << "\n";
                break;
            }

            case 7: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                if (!isSorted) {
                    copyArray(arr, sorted, N);
                    quickSortWrapper(sorted, N);
                    isSorted = true;
                    cout << "Massiv otsortirovan.\n";
                }
                int b;
                cout << "Vvedite chislo b: ";
                cin >> b;
                int cnt = countGreaterThan(sorted, N, b);
                cout << "Kolichestvo elementov > " << b << ": " << cnt << "\n";
                break;
            }

            case 8: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                if (!isSorted) {
                    copyArray(arr, sorted, N);
                    quickSortWrapper(sorted, N);
                    isSorted = true;
                    cout << "Massiv otsortirovan.\n";
                }
                int value;
                cout << "Vvedite chislo dlya poiska: ";
                cin >> value;

                const int RUNS = 1000;
                long long totalLin = 0, totalBin = 0;
                int idxLin = -1, idxBin = -1;

                for (int r = 0; r < RUNS; r++) {
                    auto t1 = steady_clock::now();
                    idxLin = linearSearch(sorted, N, value);
                    auto t2 = steady_clock::now();
                    totalLin += duration_cast<nanoseconds>(t2 - t1).count();
                }

                for (int r = 0; r < RUNS; r++) {
                    auto t1 = steady_clock::now();
                    idxBin = binarySearch(sorted, N, value);
                    auto t2 = steady_clock::now();
                    totalBin += duration_cast<nanoseconds>(t2 - t1).count();
                }

                cout << "Lineynyy poisk: indeks = " << idxLin
                     << ", srednee vremya = " << (totalLin / RUNS) << " ns\n";
                cout << "Binarnyy poisk: indeks = " << idxBin
                     << ", srednee vremya = " << (totalBin / RUNS) << " ns\n";
                if (idxLin != -1) {
                    cout << "Znachenie naydeno.\n";
                } else {
                    cout << "Znachenie ne naydeno.\n";
                }
                break;
            }

            case 9: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                int i1, i2;
                cout << "Vvedite dva indeksa (0.." << (N - 1) << "): ";
                cin >> i1 >> i2;
                if (i1 < 0 || i1 >= N || i2 < 0 || i2 >= N) {
                    cout << "Nevernye indeksy.\n";
                    break;
                }
                auto t1 = steady_clock::now();
                swap(arr[i1], arr[i2]);
                auto t2 = steady_clock::now();
                long long us = duration_cast<nanoseconds>(t2 - t1).count();
                isSorted = false;
                cout << "Elementy obmenyeny. Vremya obmena: " << us << " ns\n";
                cout << "Massiv posle obmena:\n";
                printArray(arr, N);
                break;
            }

            case 10: {
                if (!hasArray) {
                    cout << "Snachala sozdayte massiv (1 ili 2).\n";
                    break;
                }
                individualTask(arr, N);
                break;
            }

            default:
                cout << "Nevernyy vybor.\n";
                break;
        }
    }

    return 0;
}
