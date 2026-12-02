using CadsBridge.Endpoints.Testing.Models;
using CadsBridge.Infrastructure.DataLoad.Services.Testing;
using CadsBridge.Infrastructure.DataLoad.Sources.Parsers;
using FluentValidation;

namespace CadsBridge.Endpoints.Testing.Validators;

public class GetInternalFilesRequestValidator : AbstractValidator<GetInternalFilesRequest>
{

    public GetInternalFilesRequestValidator()
    {
        RuleLevelCascadeMode = CascadeMode.Stop;

        RuleFor(x => x.FileName)
            .NotNull()
            .Matches(TestingConstants.ValidE2EFilenamePattern)
            .WithMessage(TestingConstants.FilenameFormatErrorMessage)
            .Must(x => CtsmFilenameParser.TryParse(x, out CtsmFilename _))
            .WithMessage(TestingConstants.FilenameFormatErrorMessage);
    }
}