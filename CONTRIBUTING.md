# Contributing to GRIP

Thank you for your interest in contributing to GRIP! We welcome contributions from the community.

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/YOUR_USERNAME/grip.git`
3. Create a new branch: `git checkout -b feature/your-feature-name`
4. Make your changes
5. Push to your fork and submit a Pull Request

## Development Setup

```bash
# Install dependencies
go mod download

# Run tests
make test-all

# Run with race detector
make race

# Format code
make fmt

# Run linter
make lint

# Run vet
make vet
```

## Testing Requirements

All contributions must:
- Pass `go vet ./...` with no issues
- Pass all existing tests: `go test ./...`
- Include tests for new functionality
- Maintain or improve test coverage

## Running Tests

```bash
# Quick tests
make test-all

# Extended tests (fuzz + chaos + amplifier)
make test-extended

# Full developer flow
make dev
```

## Code Style

- Follow standard Go conventions
- Run `make fmt` to format your code
- Use meaningful variable and function names
- Add comments for exported functions and types
- Keep functions focused and testable

## Pull Request Process

1. Update the README if needed
2. Ensure all tests pass locally
3. Add tests for new features
4. Update documentation
5. Submit your PR with a clear description of changes
6. Be responsive to review feedback

## Issue Reporting

Please use GitHub Issues to report bugs. Include:
- Steps to reproduce
- Expected behavior
- Actual behavior
- Go version and environment details

## License

By contributing to GRIP, you agree that your contributions will be licensed under the same license as the project.

## Questions?

Feel free to open an issue or discussion if you have questions about contributing.

Happy coding! 🚀
