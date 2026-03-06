name: Pull Request Template
description: Standard PR template

## Description
<!-- Provide a brief description of your changes -->

## Type of Change
- [ ] Bug fix (fixes an issue)
- [ ] New feature (adds functionality)
- [ ] Breaking change (changes existing functionality)
- [ ] Documentation update

## Related Issues
<!-- Link to related issues: Fixes #123 -->

## Changes Made
<!-- Describe your changes in detail -->

## Testing
- [ ] I have tested this locally
- [ ] I have added tests for new functionality
- [ ] All tests pass: `make test-all`
- [ ] No race conditions: `make race`
- [ ] Code is formatted: `make fmt`
- [ ] No vet issues: `make vet`

## Checklist
- [ ] I have read the CONTRIBUTING.md guide
- [ ] I have updated the documentation
- [ ] I have tested my changes
- [ ] I have run `make dev` successfully
- [ ] My code follows the project's code style
- [ ] I have added appropriate comments

## Verification
Please verify that your changes work correctly:

```bash
make test-all      # Run all tests
make vet           # Check for issues
make fmt           # Format code
make dev           # Full developer flow
```

---
*Thank you for contributing to GRIP!*
