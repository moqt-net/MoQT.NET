# Contributing

Thanks for your interest. The library is at an early stage, so please open an issue before you start anything bigger than a small fix.

## Sending a change

1. Fork the repository and make your change on a branch.
2. Write the test first, for the outcome the draft asks for, and see it fail. Then write the least code that passes.
3. Run `dotnet build`, `dotnet format` and `dotnet test`. Warnings count as errors.
4. Open a pull request that says what changes and why. Keep it to one idea, and under about 300 changed lines.

A test waits for an event, not for a time, because any time is too short on some machine. For our own limits there's `TestClock`, which a test moves by itself. `repeat.yml` runs all tests many times each night, to find those that only fail now and then.

Before you add code, check whether existing code can be reshaped to do the job.

Give each type a file of its own, unless it's nested in another type.

A method that applications call and that returns a task uses `async` and `await`, even if it only passes on another task. That way, every error comes from the task. Small internal methods can leave them out.

A timing or limit that the drafts don't set gets a public setting, with our choice as its default.

Pull requests are squashed into one commit when they're merged. If this is your first one, a maintainer has to approve the checks before they run.

## Work from the specification

MoQT.NET is written from the IETF drafts, not from other MoQ implementations. Please don't copy or translate code from another library.

Name the draft and section in each protocol test. If the draft is unclear, say how you read it.

## License

By contributing, you agree that your contribution is licensed under the [MIT License](LICENSE).
