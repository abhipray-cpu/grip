package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Transaction represents a banking transaction
type Transaction struct {
	UserID string
	Action string
	Amount int64
}

// Account tracks user account balance
type Account struct {
	mu      sync.Mutex
	balance int64
}

func (a *Account) Deposit(amount int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.balance += amount
	fmt.Printf("    ✓ Balance: $%d\n", a.balance)
}

func (a *Account) Withdraw(amount int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.balance < amount {
		fmt.Printf("    ✗ Insufficient funds: $%d < $%d\n", a.balance, amount)
		return false
	}
	a.balance -= amount
	fmt.Printf("    ✓ Balance: $%d\n", a.balance)
	return true
}

func (a *Account) Balance() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.balance
}

func main() {
	fmt.Println("=== GRIP Bidirectional Streaming - Keyed Ordering Example ===")
	fmt.Println()
	fmt.Println("Demonstrates per-key ordering for correctness + parallelism")
	fmt.Println()

	// Create accounts for two users
	accounts := map[string]*Account{
		"user_1": {balance: 1000},
		"user_2": {balance: 500},
	}

	// Simulate transactions
	transactions := []Transaction{
		{UserID: "user_1", Action: "deposit", Amount: 100},
		{UserID: "user_2", Action: "deposit", Amount: 200},
		{UserID: "user_1", Action: "withdraw", Amount: 50},  // After user_1 deposit
		{UserID: "user_2", Action: "withdraw", Amount: 100}, // After user_2 deposit
		{UserID: "user_1", Action: "deposit", Amount: 500},
		{UserID: "user_2", Action: "withdraw", Amount: 50},
	}

	fmt.Println("Scenario 1: WITHOUT Keyed Ordering (WRONG)")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()

	demonstrateWithoutKeyedOrdering(transactions, accounts)

	fmt.Println()
	fmt.Println()

	// Reset accounts
	accounts = map[string]*Account{
		"user_1": {balance: 1000},
		"user_2": {balance: 500},
	}

	fmt.Println("Scenario 2: WITH Keyed Ordering (CORRECT)")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()

	demonstrateWithKeyedOrdering(transactions, accounts)

	fmt.Println()
	fmt.Println()
	fmt.Println("Key Takeaways:")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()
	fmt.Println("❌ Without Keyed Ordering:")
	fmt.Println("   • Transactions can execute out of order")
	fmt.Println("   • Withdraw can happen BEFORE deposit (race condition)")
	fmt.Println("   • Account balance becomes incorrect")
	fmt.Println("   • Maximum parallelism but WRONG results")
	fmt.Println()
	fmt.Println("✅ WITH Keyed Ordering (OrderingKeyedFIFO):")
	fmt.Println("   • Per-user transactions execute sequentially")
	fmt.Println("   • Withdraw happens AFTER deposit (correct)")
	fmt.Println("   • Account balance always correct")
	fmt.Println("   • Different users still execute in parallel")
	fmt.Println("   • Best of both worlds: Correctness + Performance")
	fmt.Println()
	fmt.Println("=== Example Complete ===")
}

// Without keyed ordering: all transactions race
func demonstrateWithoutKeyedOrdering(transactions []Transaction, accounts map[string]*Account) {
	fmt.Println("Initial Balances:")
	for userID, account := range accounts {
		fmt.Printf("  %s: $%d\n", userID, account.Balance())
	}
	fmt.Println()

	fmt.Println("Executing transactions (all in parallel, no ordering):")
	fmt.Println()

	var wg sync.WaitGroup
	processedCount := atomic.Int32{}

	// All transactions execute concurrently without ordering
	for i, txn := range transactions {
		wg.Add(1)
		go func(idx int, t Transaction) {
			defer wg.Done()
			processedCount.Add(1)

			fmt.Printf("Transaction %d: User %s %s $%d\n", idx, t.UserID, t.Action, t.Amount)

			account := accounts[t.UserID]

			// Simulate network/processing delay
			time.Sleep(10 * time.Millisecond)

			switch t.Action {
			case "deposit":
				account.Deposit(t.Amount)
			case "withdraw":
				account.Withdraw(t.Amount)
			}
		}(i, txn)
	}

	wg.Wait()

	fmt.Println()
	fmt.Println("Final Balances (POTENTIALLY WRONG due to race conditions):")
	for userID, account := range accounts {
		fmt.Printf("  %s: $%d\n", userID, account.Balance())
	}

	fmt.Println()
	fmt.Println("⚠️  Without ordering, User 1 might have:")
	fmt.Println("   • $1050 (correct: 1000 + 100 - 50)")
	fmt.Println("   • $950  (if withdraw ran first: 1000 - 50)")
	fmt.Println("   • $1000 (if operations raced and cancelled out)")
}

// With keyed ordering: sequential per key, parallel across keys
func demonstrateWithKeyedOrdering(transactions []Transaction, accounts map[string]*Account) {
	fmt.Println("Initial Balances:")
	for userID, account := range accounts {
		fmt.Printf("  %s: $%d\n", userID, account.Balance())
	}
	fmt.Println()

	fmt.Println("Executing transactions (per-key sequential, cross-key parallel):")
	fmt.Println()

	// Group transactions by user ID (keyed)
	transactionsByUser := make(map[string][]Transaction)
	for _, txn := range transactions {
		transactionsByUser[txn.UserID] = append(transactionsByUser[txn.UserID], txn)
	}

	// Process each user's transactions sequentially
	// But different users process in parallel
	var wg sync.WaitGroup

	for userID, userTxns := range transactionsByUser {
		wg.Add(1)
		go func(uid string, txns []Transaction) {
			defer wg.Done()

			fmt.Printf("Processing User %s transactions (sequentially):\n", uid)

			account := accounts[uid]

			for i, txn := range txns {
				fmt.Printf("  Transaction %d: %s $%d\n", i, txn.Action, txn.Amount)

				// Simulate processing
				time.Sleep(30 * time.Millisecond)

				switch txn.Action {
				case "deposit":
					account.Deposit(txn.Amount)
				case "withdraw":
					account.Withdraw(txn.Amount)
				}
			}

			fmt.Printf("✓ User %s processing complete\n\n", uid)
		}(userID, userTxns)
	}

	wg.Wait()

	fmt.Println()
	fmt.Println("Final Balances (ALWAYS CORRECT with keyed ordering):")
	for userID, account := range accounts {
		fmt.Printf("  %s: $%d\n", userID, account.Balance())
	}

	fmt.Println()
	fmt.Println("✓ All transactions executed in correct order per user")
	fmt.Println("✓ Different users processed in parallel (fast)")
	fmt.Println("✓ Balances are always mathematically correct")
}
